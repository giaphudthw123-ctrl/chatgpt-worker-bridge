import asyncio
import hmac
import json
import math
import time
from typing import Any, Literal
from uuid import uuid4

from fastapi import APIRouter, Request as FastAPIRequest
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field

from .bridge import TERMINAL, Bridge, Job, Session
from .config import Settings
from .provider import Message, ProviderError, Turn

API_VERSION = "0.2.0"


def openai_error_response(
    status_code: int,
    message: str,
    error_type: str,
    *,
    code: str | None = None,
    param: str | None = None,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    return JSONResponse(
        status_code=status_code,
        content={
            "error": {
                "message": message,
                "type": error_type,
                "param": param,
                "code": code,
            }
        },
        headers=headers,
    )


def _is_cjk_char(ch: str) -> bool:
    cp = ord(ch)
    return (
        0x4E00 <= cp <= 0x9FFF
        or 0x3400 <= cp <= 0x4DBF
        or 0x3040 <= cp <= 0x309F
        or 0x30A0 <= cp <= 0x30FF
        or 0xAC00 <= cp <= 0xD7AF
        or 0x3000 <= cp <= 0x303F
        or 0xFF00 <= cp <= 0xFFEF
    )


def estimate_tokens(text: str) -> int:
    """Rune/CJK-aware token estimation heuristic."""
    if not text:
        return 0
    cjk = sum(1 for ch in text if _is_cjk_char(ch))
    other = len(text) - cjk
    return cjk + math.ceil(other / 4)


def extract_content_text(content: str | list[dict[str, Any]] | None) -> str:
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    parts: list[str] = []
    for item in content:
        if not isinstance(item, dict):
            continue
        item_type = item.get("type")
        if item_type in {"text", "input_text"} and isinstance(item.get("text"), str):
            parts.append(item["text"])
        elif item_type in {"image_url", "input_image"}:
            # Multimodal image parts are accepted without crashing; text-only providers ignore image URLs.
            continue
    return "\n".join(parts)


class StreamOptions(BaseModel):
    model_config = ConfigDict(extra="ignore")
    include_usage: bool = False


class ChatMessage(BaseModel):
    model_config = ConfigDict(extra="ignore")
    role: Literal["system", "developer", "user", "assistant", "tool"]
    content: str | list[dict[str, Any]] | None = None
    name: str | None = None
    tool_calls: list[dict[str, Any]] | None = None
    tool_call_id: str | None = None


class ChatCompletionRequest(BaseModel):
    model_config = ConfigDict(extra="ignore")
    model: str
    messages: list[ChatMessage]
    stream: bool = False
    stream_options: StreamOptions | None = None
    temperature: float | None = None
    top_p: float | None = None
    max_tokens: int | None = None
    max_completion_tokens: int | None = None
    stop: str | list[str] | None = None
    n: int = 1
    user: str | None = None
    timeout: float | None = Field(default=None)


def _validate_chat_request(req: ChatCompletionRequest) -> JSONResponse | None:
    if not req.model or not req.model.strip():
        return openai_error_response(
            400, "model must be a non-empty string.", "invalid_request_error", code="invalid_parameter", param="model"
        )
    if not req.messages:
        return openai_error_response(
            400, "messages array cannot be empty.", "invalid_request_error", code="invalid_parameter", param="messages"
        )
    if req.temperature is not None and not (0.0 <= req.temperature <= 2.0):
        return openai_error_response(
            400,
            "temperature must be between 0.0 and 2.0.",
            "invalid_request_error",
            code="invalid_parameter",
            param="temperature",
        )
    if req.top_p is not None and not (0.0 <= req.top_p <= 1.0):
        return openai_error_response(
            400,
            "top_p must be between 0.0 and 1.0.",
            "invalid_request_error",
            code="invalid_parameter",
            param="top_p",
        )
    if req.max_tokens is not None and req.max_tokens < 1:
        return openai_error_response(
            400,
            "max_tokens must be >= 1.",
            "invalid_request_error",
            code="invalid_parameter",
            param="max_tokens",
        )
    if req.max_completion_tokens is not None and req.max_completion_tokens < 1:
        return openai_error_response(
            400,
            "max_completion_tokens must be >= 1.",
            "invalid_request_error",
            code="invalid_parameter",
            param="max_completion_tokens",
        )
    if req.n < 1:
        return openai_error_response(
            400, "n must be >= 1.", "invalid_request_error", code="invalid_parameter", param="n"
        )
    if req.timeout is not None and not (0 < req.timeout <= 3600):
        return openai_error_response(
            400,
            "timeout must be between 0 and 3600 seconds.",
            "invalid_request_error",
            code="invalid_parameter",
            param="timeout",
        )

    all_texts = [extract_content_text(m.content).strip() for m in req.messages]
    if not any(all_texts):
        return openai_error_response(
            400,
            "all messages have empty content.",
            "invalid_request_error",
            code="invalid_parameter",
            param="messages",
        )
    return None


def map_provider_error_to_openai(
    code: str, message: str, retry_after: int | None = None
) -> JSONResponse:
    headers = {"Retry-After": str(retry_after)} if retry_after is not None else None
    if code in {"unsupported", "model_not_found"}:
        return openai_error_response(404, message, "invalid_request_error", code="model_not_found")
    if code == "invalid_request":
        return openai_error_response(400, message, "invalid_request_error", code="invalid_request")
    if code == "session_busy":
        return openai_error_response(409, message, "invalid_request_error", code="session_busy")
    if code in {"bridge_busy", "rate_limit"}:
        err_code = "concurrency_limit" if code == "bridge_busy" else "rate_limit_exceeded"
        return openai_error_response(429, message, "rate_limit_error", code=err_code, headers=headers)
    if code in {"auth_required", "challenge_detected", "worker_unavailable"}:
        return openai_error_response(503, message, "service_unavailable", code=code, headers=headers)
    if code == "upstream_auth":
        return openai_error_response(502, message, "api_error", code="upstream_auth_error")
    if code == "timeout":
        return openai_error_response(504, message, "timeout_error", code="upstream_timeout")
    if code in {"connection", "upstream_error", "provider_error"}:
        return openai_error_response(502, message, "api_error", code="upstream_error", headers=headers)
    return openai_error_response(500, message, "api_error", code=code or "internal_error", headers=headers)


def check_bearer_auth(request: FastAPIRequest, api_key: str) -> JSONResponse | None:
    normalized_key = api_key.strip()
    if not normalized_key:
        return None
    auth = request.headers.get("authorization") or ""
    if not auth.lower().startswith("bearer "):
        return openai_error_response(
            401,
            "Missing or invalid Authorization Bearer token.",
            "authentication_error",
            code="invalid_api_key",
        )
    token = auth[7:].strip()
    if not hmac.compare_digest(token.encode("utf-8"), normalized_key.encode("utf-8")):
        return openai_error_response(
            401,
            "Invalid API key provided.",
            "authentication_error",
            code="invalid_api_key",
        )
    return None


def _build_session_and_message(
    bridge: Bridge, messages: list[ChatMessage], session_id_header: str | None
) -> tuple[Session, Message, bool, str]:
    """Returns (session, message, is_ephemeral, combined_prompt_text_for_tokens)."""
    system_parts: list[str] = []
    conversation: list[tuple[str, str]] = []
    for msg in messages:
        text = extract_content_text(msg.content).strip()
        if not text:
            continue
        if msg.role in {"system", "developer"}:
            system_parts.append(text)
        else:
            conversation.append((msg.role, text))

    system_context = "\n\n".join(system_parts)
    prompt_text_for_tokens = "\n".join(
        part for part in [system_context, *(t for _, t in conversation)] if part
    )

    if session_id_header:
        session = bridge.sessions.get(session_id_header)
        if session is None:
            raise ProviderError("session_not_found", f"Session {session_id_header!r} not found.")
        last_prompt = conversation[-1][1] if conversation else system_context
        return session, Message(last_prompt, system_context, ()), False, prompt_text_for_tokens

    session = bridge.new()
    if not conversation:
        return session, Message(system_context, "", ()), True, prompt_text_for_tokens

    # Populate prior turns into ephemeral session history; keep final message as prompt.
    pending_user: str | None = None
    for role, text in conversation[:-1]:
        if role == "user":
            if pending_user is not None:
                session.history.append(Turn(Message(pending_user, "", ()), ""))
            pending_user = text
        elif role == "assistant":
            if pending_user is not None:
                session.history.append(Turn(Message(pending_user, "", ()), text))
                pending_user = None
            else:
                session.history.append(Turn(Message("", "", ()), text))
        else:
            if pending_user is not None:
                pending_user = f"{pending_user}\n\n{text}"
            else:
                pending_user = text

    last_role, last_text = conversation[-1]
    if pending_user is not None:
        if last_role == "user":
            session.history.append(Turn(Message(pending_user, "", ()), ""))
            final_prompt = last_text
        else:
            final_prompt = f"{pending_user}\n\n{last_text}"
    else:
        final_prompt = last_text

    return session, Message(final_prompt, system_context, ()), True, prompt_text_for_tokens


async def _wait_for_job(job: Job) -> None:
    while job.status not in TERMINAL:
        changed = job.changed
        if job.status in TERMINAL:
            break
        await changed.wait()


async def _cleanup_ephemeral(bridge: Bridge, session: Session, job: Job) -> None:
    if job.status not in TERMINAL:
        bridge.cancel(job)
    if session.active is not None and not session.active.done():
        try:
            await asyncio.wait_for(asyncio.shield(session.active), timeout=1.0)
        except (TimeoutError, asyncio.CancelledError, Exception):
            pass
    bridge.remove_session(session.id)


def create_openai_router(bridge: Bridge, settings: Settings, started_at: float) -> APIRouter:
    router = APIRouter()
    created_at = int(time.time())

    async def _list_provider_models() -> list[str]:
        hook = getattr(bridge.provider, "list_models", None)
        if callable(hook):
            result = await hook()
            if isinstance(result, list):
                return [str(m) for m in result]
        return list(bridge.provider.models)

    def _status_payload() -> dict[str, Any]:
        status_hook = getattr(bridge.provider, "status", None)
        provider_status = status_hook() if callable(status_hook) else {"ready": True}
        ready = bool(provider_status.get("ready", True)) if isinstance(provider_status, dict) else True
        return {
            "status": "ok" if ready else "degraded",
            "provider": bridge.provider.name,
            "ready": ready,
            "active_jobs": len(bridge.running),
            "max_concurrent": bridge.max_concurrent,
            "uptime_seconds": round(max(0.0, time.monotonic() - started_at), 3),
            "provider_status": provider_status,
        }

    @router.get("/health")
    async def health():
        return {
            "status": "ok",
            "service": "chatgpt-worker-bridge",
            "version": API_VERSION,
        }

    @router.get("/status")
    async def status():
        return _status_payload()

    @router.get("/v1/status")
    async def v1_status(request: FastAPIRequest):
        auth_err = check_bearer_auth(request, settings.api_key)
        if auth_err is not None:
            return auth_err
        return _status_payload()

    @router.get("/v1/models")
    async def list_models(request: FastAPIRequest):
        auth_err = check_bearer_auth(request, settings.api_key)
        if auth_err is not None:
            return auth_err
        models = await _list_provider_models()
        return {
            "object": "list",
            "data": [
                {
                    "id": model_id,
                    "object": "model",
                    "created": created_at,
                    "owned_by": "chatgpt-worker-bridge",
                }
                for model_id in models
            ],
        }

    @router.get("/v1/models/{model_id:path}")
    async def get_model(model_id: str, request: FastAPIRequest):
        auth_err = check_bearer_auth(request, settings.api_key)
        if auth_err is not None:
            return auth_err
        models = await _list_provider_models()
        if model_id not in models:
            return openai_error_response(
                404,
                f"The model {model_id!r} does not exist.",
                "invalid_request_error",
                code="model_not_found",
            )
        return {
            "id": model_id,
            "object": "model",
            "created": created_at,
            "owned_by": "chatgpt-worker-bridge",
        }

    @router.post("/v1/chat/completions")
    async def chat_completions(req: ChatCompletionRequest, request: FastAPIRequest):
        auth_err = check_bearer_auth(request, settings.api_key)
        if auth_err is not None:
            return auth_err

        validation_err = _validate_chat_request(req)
        if validation_err is not None:
            return validation_err

        session_id_header = request.headers.get("x-cwb-session-id")
        try:
            session, message, is_ephemeral, prompt_text_for_tokens = _build_session_and_message(
                bridge, req.messages, session_id_header
            )
        except ProviderError as exc:
            if exc.code == "session_not_found":
                return openai_error_response(
                    404, str(exc), "invalid_request_error", code="session_not_found"
                )
            return map_provider_error_to_openai(exc.code, str(exc), exc.retry_after)

        timeout = req.timeout if req.timeout is not None else settings.upstream_timeout_seconds
        try:
            job = bridge.submit(session, message, req.model, timeout)
        except ProviderError as exc:
            if is_ephemeral:
                bridge.remove_session(session.id)
            return map_provider_error_to_openai(exc.code, str(exc), exc.retry_after)

        completion_id = f"chatcmpl-{uuid4().hex}"
        created = int(time.time())
        prompt_tokens = estimate_tokens(prompt_text_for_tokens)

        if not req.stream:
            try:
                await _wait_for_job(job)
                if job.status == "failed":
                    err = job.error or {}
                    return map_provider_error_to_openai(
                        str(err.get("code", "provider_error")),
                        str(err.get("message", "Provider failed.")),
                        err.get("retry_after"),
                    )
                if job.status == "cancelled":
                    return openai_error_response(
                        500, "Request was cancelled.", "api_error", code="request_cancelled"
                    )
                reply_text = job.reply
                completion_tokens = estimate_tokens(reply_text)
                return {
                    "id": completion_id,
                    "object": "chat.completion",
                    "created": created,
                    "model": req.model,
                    "choices": [
                        {
                            "index": 0,
                            "message": {
                                "role": "assistant",
                                "content": reply_text,
                            },
                            "finish_reason": "stop",
                        }
                    ],
                    "usage": {
                        "prompt_tokens": prompt_tokens,
                        "completion_tokens": completion_tokens,
                        "total_tokens": prompt_tokens + completion_tokens,
                    },
                }
            finally:
                if is_ephemeral:
                    await _cleanup_ephemeral(bridge, session, job)

        include_usage = bool(req.stream_options and req.stream_options.include_usage)

        async def sse_generator():
            cursor = 0
            sent_role = False
            collected_chunks: list[str] = []
            try:
                while True:
                    if await request.is_disconnected():
                        bridge.cancel(job)
                        return

                    while cursor < len(job.events):
                        event, data = job.events[cursor]
                        cursor += 1
                        if event == "delta":
                            text = data.get("text", "")
                            if not text:
                                continue
                            collected_chunks.append(text)
                            delta_obj: dict[str, Any] = {"content": text}
                            if not sent_role:
                                delta_obj = {"role": "assistant", "content": text}
                                sent_role = True
                            chunk_payload = {
                                "id": completion_id,
                                "object": "chat.completion.chunk",
                                "created": created,
                                "model": req.model,
                                "choices": [
                                    {
                                        "index": 0,
                                        "delta": delta_obj,
                                        "finish_reason": None,
                                    }
                                ],
                            }
                            yield f"data: {json.dumps(chunk_payload, ensure_ascii=False)}\n\n"

                    if job.status in TERMINAL:
                        if job.status == "failed":
                            err = job.error or {}
                            err_msg = str(err.get("message", "Provider failed."))
                            delta_obj = {"content": f"[ERROR] {err_msg}"}
                            if not sent_role:
                                delta_obj = {"role": "assistant", "content": f"[ERROR] {err_msg}"}
                                sent_role = True
                            err_chunk = {
                                "id": completion_id,
                                "object": "chat.completion.chunk",
                                "created": created,
                                "model": req.model,
                                "choices": [
                                    {
                                        "index": 0,
                                        "delta": delta_obj,
                                        "finish_reason": "stop",
                                    }
                                ],
                            }
                            yield f"data: {json.dumps(err_chunk, ensure_ascii=False)}\n\n"
                            yield "data: [DONE]\n\n"
                            return

                        if not sent_role:
                            role_chunk = {
                                "id": completion_id,
                                "object": "chat.completion.chunk",
                                "created": created,
                                "model": req.model,
                                "choices": [
                                    {
                                        "index": 0,
                                        "delta": {"role": "assistant", "content": ""},
                                        "finish_reason": None,
                                    }
                                ],
                            }
                            yield f"data: {json.dumps(role_chunk, ensure_ascii=False)}\n\n"
                            sent_role = True

                        final_chunk = {
                            "id": completion_id,
                            "object": "chat.completion.chunk",
                            "created": created,
                            "model": req.model,
                            "choices": [
                                {
                                    "index": 0,
                                    "delta": {},
                                    "finish_reason": "stop",
                                }
                            ],
                        }
                        yield f"data: {json.dumps(final_chunk, ensure_ascii=False)}\n\n"

                        if include_usage:
                            completion_tokens = estimate_tokens("".join(collected_chunks))
                            usage_chunk = {
                                "id": completion_id,
                                "object": "chat.completion.chunk",
                                "created": created,
                                "model": req.model,
                                "choices": [],
                                "usage": {
                                    "prompt_tokens": prompt_tokens,
                                    "completion_tokens": completion_tokens,
                                    "total_tokens": prompt_tokens + completion_tokens,
                                },
                            }
                            yield f"data: {json.dumps(usage_chunk, ensure_ascii=False)}\n\n"

                        yield "data: [DONE]\n\n"
                        return

                    changed = job.changed
                    try:
                        await asyncio.wait_for(changed.wait(), timeout=0.5)
                    except TimeoutError:
                        continue
            except asyncio.CancelledError:
                bridge.cancel(job)
                raise
            finally:
                if job.status not in TERMINAL:
                    bridge.cancel(job)
                if is_ephemeral:
                    await _cleanup_ephemeral(bridge, session, job)

        return StreamingResponse(
            sse_generator(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    return router
