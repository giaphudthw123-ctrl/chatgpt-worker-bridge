import asyncio
import base64
import binascii
import json
import time
from contextlib import asynccontextmanager
from typing import Annotated
from urllib.parse import quote
from uuid import uuid4

from fastapi import FastAPI, Header, HTTPException, Request as FastAPIRequest, WebSocket
from fastapi.exception_handlers import http_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response, StreamingResponse
from pydantic import BaseModel, Field, field_validator
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.middleware.trustedhost import TrustedHostMiddleware

from .bridge import TERMINAL, Bridge, Job, Session
from .config import Settings
from .extension_provider import ExtensionWebSocketProvider
from .logging_config import request_id_var
from .manual import Handoff, ManualProvider
from .openai_api import (
    API_VERSION,
    check_bearer_auth,
    create_openai_router,
    openai_error_response,
)
from .provider import File, Message, MockProvider, Provider, ProviderError
from .ratelimit import SlidingWindowRateLimiter, client_ip_for, rate_limit_exceeded_response

MAX_FILE_BYTES = 2 * 1024 * 1024
MAX_FILES = 4


def valid_filename(name: str) -> bool:
    return (
        bool(name.strip()) and name not in {".", ".."}
        and not any(character in '/\\:<>"|?*' or ord(character) < 32 for character in name)
        and not name.endswith((" ", "."))
    )


class Upload(BaseModel):
    name: str = Field(min_length=1, max_length=200)
    data: str = Field(max_length=4 * ((MAX_FILE_BYTES + 2) // 3), repr=False)

    @field_validator("name")
    @classmethod
    def check_name(cls, value: str) -> str:
        if not valid_filename(value):
            raise ValueError("Use a simple filename without path separators.")
        return value

    def file(self) -> File:
        try:
            content = base64.b64decode(self.data, validate=True)
        except (binascii.Error, ValueError) as exc:
            raise HTTPException(422, "Invalid file encoding.") from exc
        if len(content) > MAX_FILE_BYTES:
            raise HTTPException(422, "Each file must be at most 2 MiB.")
        return File(self.name, content)


class Submission(BaseModel):
    prompt: str = Field(min_length=1, max_length=32_000)
    context: str = Field(default="", max_length=128_000)
    files: list[Upload] = Field(default_factory=list, max_length=MAX_FILES)
    model: str = Field(default="default", min_length=1, max_length=100)
    timeout: float = Field(default=120, gt=0, le=3600)

    @field_validator("prompt")
    @classmethod
    def check_prompt(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("Enter a prompt.")
        return value


class HandoffResult(BaseModel):
    text: str = Field(default="", max_length=256_000)
    files: list[Upload] = Field(default_factory=list, max_length=MAX_FILES)


def file_response(file: File) -> Response:
    return Response(file.data, media_type="application/octet-stream", headers={
        "Content-Disposition": f"attachment; filename*=UTF-8''{quote(file.name, safe='')}",
        "X-Content-Type-Options": "nosniff",
    })


async def stream_events(job: Job, cursor: int):
    while True:
        while cursor < len(job.events):
            event, data = job.events[cursor]
            cursor += 1
            payload = json.dumps(data, ensure_ascii=False)
            yield f"id: {cursor}\nevent: {event}\ndata: {payload}\n\n"
        if job.status in TERMINAL:
            return
        changed = job.changed
        try:
            await asyncio.wait_for(changed.wait(), timeout=10)
        except TimeoutError:
            yield ": heartbeat\n\n"


def create_app(
    provider: Provider | None = None,
    max_concurrent: int = 4,
    settings: Settings | None = None,
) -> FastAPI:
    if max_concurrent < 1:
        raise ValueError("max_concurrent must be positive")
    active_settings = Settings(_env_file=None) if settings is None else settings
    bridge = Bridge(MockProvider() if provider is None else provider, max_concurrent)
    started_at = time.monotonic()

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        yield
        await bridge.close()

    app = FastAPI(title="ChatGPT Worker Bridge", version=API_VERSION, lifespan=lifespan)

    if active_settings.rate_limit_enabled:
        limiter = SlidingWindowRateLimiter(
            window_ms=active_settings.rate_limit_window_ms,
            max_requests=active_settings.rate_limit_max_requests,
        )

        @app.middleware("http")
        async def rate_limit_middleware(request: FastAPIRequest, call_next):
            if request.url.path == "/health":
                return await call_next(request)
            result = limiter.check(client_ip_for(request))
            if not result.allowed:
                return rate_limit_exceeded_response(result)
            response = await call_next(request)
            response.headers["X-RateLimit-Limit"] = str(result.limit)
            response.headers["X-RateLimit-Remaining"] = str(result.remaining)
            return response

    normalized_api_key = active_settings.api_key.strip()
    if normalized_api_key:
        @app.middleware("http")
        async def bearer_auth_middleware(request: FastAPIRequest, call_next):
            if request.method == "OPTIONS" or request.url.path == "/health":
                return await call_next(request)
            if active_settings.auth_all_endpoints or request.url.path.startswith("/v1/"):
                auth_err = check_bearer_auth(request, normalized_api_key)
                if auth_err is not None:
                    return auth_err
            return await call_next(request)

    @app.middleware("http")
    async def request_id_middleware(request: FastAPIRequest, call_next):
        raw_id = (request.headers.get("x-request-id") or "").strip()
        if 1 <= len(raw_id) <= 128 and all(33 <= ord(ch) <= 126 for ch in raw_id):
            req_id = raw_id
        else:
            req_id = uuid4().hex
        token = request_id_var.set(req_id)
        try:
            response = await call_next(request)
        finally:
            request_id_var.reset(token)
        response.headers["X-Request-ID"] = req_id
        return response

    if active_settings.cors_origins:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=active_settings.cors_origins,
            allow_credentials=False,
            allow_methods=["GET", "POST", "PUT", "DELETE", "OPTIONS", "PATCH"],
            allow_headers=["*"],
        )
    else:
        @app.middleware("http")
        async def local_client_only(request: FastAPIRequest, call_next):
            origin = request.headers.get("origin")
            accepted = f"{request.url.scheme}://{request.headers.get('host')}"
            if origin is not None and origin != accepted:
                return JSONResponse({"detail": "Cross-origin requests are disabled."}, status_code=403)
            return await call_next(request)

    allowed_hosts = active_settings.allowed_hosts or ["localhost", "127.0.0.1"]
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=allowed_hosts)

    @app.exception_handler(RequestValidationError)
    async def validation_error(request: FastAPIRequest, exc: RequestValidationError):
        errors = [
            {"loc": item["loc"], "msg": item["msg"], "type": item["type"]}
            for item in exc.errors()
        ]
        if request.url.path.startswith("/v1/"):
            first_msg = errors[0]["msg"] if errors else "Invalid request payload."
            first_loc = ".".join(str(p) for p in errors[0]["loc"]) if errors else None
            return openai_error_response(
                400,
                first_msg,
                "invalid_request_error",
                code="invalid_request",
                param=first_loc,
            )
        return JSONResponse({"detail": errors}, status_code=422)

    @app.exception_handler(StarletteHTTPException)
    async def custom_http_exception_handler(request: FastAPIRequest, exc: StarletteHTTPException):
        if request.url.path.startswith("/v1/"):
            error_type = "invalid_request_error" if exc.status_code < 500 else "api_error"
            code = "not_found" if exc.status_code == 404 else None
            return openai_error_response(
                exc.status_code,
                str(exc.detail),
                error_type,
                code=code,
                headers=dict(exc.headers) if exc.headers else None,
            )
        return await http_exception_handler(request, exc)

    app.include_router(create_openai_router(bridge, active_settings, started_at))

    def session_for(session_id: str) -> Session:
        session = bridge.sessions.get(session_id)
        if session is None:
            raise HTTPException(404, "Session not found.")
        return session

    def job_for(request_id: str) -> Job:
        job = bridge.jobs.get(request_id)
        if job is None:
            raise HTTPException(404, "Request not found.")
        return job

    def handoff_for(request_id: str) -> Handoff:
        job = job_for(request_id)
        if not isinstance(bridge.provider, ManualProvider):
            raise HTTPException(409, "Start the API with --provider manual to use handoffs.")
        if job.status in TERMINAL:
            raise HTTPException(409, "This request has already ended.")
        try:
            return bridge.provider.get(request_id)
        except ProviderError as exc:
            raise HTTPException(409, str(exc)) from exc

    def submit(session: Session, data: Submission) -> dict:
        message = Message(data.prompt, data.context, tuple(upload.file() for upload in data.files))
        try:
            return bridge.submit(session, message, data.model, data.timeout).view()
        except ProviderError as exc:
            status = {"bridge_busy": 429, "session_busy": 409}.get(exc.code, 422)
            headers = {"Retry-After": str(exc.retry_after)} if exc.retry_after is not None else None
            raise HTTPException(status, {"code": exc.code, "message": str(exc)}, headers) from exc

    @app.get("/doctor")
    async def doctor():
        payload: dict[str, object] = {
            "status": "ok",
            "provider": bridge.provider.name,
            "models": bridge.provider.models,
            "supports_files": bridge.provider.supports_files,
            "manual_handoff": isinstance(bridge.provider, ManualProvider),
            "max_concurrent": bridge.max_concurrent,
        }
        status_hook = getattr(bridge.provider, "status", None)
        if callable(status_hook):
            payload["provider_status"] = status_hook()
        return payload

    @app.post("/sessions", status_code=201)
    async def new_session():
        return bridge.new().view()

    @app.get("/sessions")
    async def list_sessions():
        return [session.view() for session in bridge.sessions.values()]

    @app.post("/sessions/{session_id}/send", status_code=202)
    async def send(session_id: str, data: Submission):
        return submit(session_for(session_id), data)

    @app.post("/sessions/{session_id}/continue", status_code=202)
    async def continue_session(session_id: str, data: Submission):
        session = session_for(session_id)
        if not session.history:
            raise HTTPException(409, "The session has no completed turns. Use send for the first turn.")
        return submit(session, data)

    @app.get("/requests/{request_id}")
    async def status(request_id: str):
        return job_for(request_id).view()

    @app.get("/requests/{request_id}/result")
    async def result(request_id: str):
        job = job_for(request_id)
        if job.status not in TERMINAL:
            raise HTTPException(409, "The request is still running. Use status or stream events.")
        return job.result()

    @app.post("/requests/{request_id}/cancel")
    async def cancel(request_id: str):
        job = job_for(request_id)
        bridge.cancel(job)
        return job.view()

    @app.get("/requests/{request_id}/events")
    async def events(
        request_id: str,
        last_event_id: Annotated[int, Header(ge=0)] = 0,
    ):
        job = job_for(request_id)
        if last_event_id > len(job.events):
            raise HTTPException(400, "Last-Event-ID exceeds the last event for this request.")
        return StreamingResponse(
            stream_events(job, last_event_id),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    @app.get("/requests/{request_id}/handoff")
    async def handoff(request_id: str):
        return handoff_for(request_id).view()

    @app.get("/requests/{request_id}/handoff/files/{index}")
    async def handoff_file(request_id: str, index: int):
        files = handoff_for(request_id).request.message.files
        if not 1 <= index <= len(files):
            raise HTTPException(404, "Input file not found.")
        return file_response(files[index - 1])

    @app.post("/requests/{request_id}/handoff", status_code=202)
    async def complete_handoff(request_id: str, data: HandoffResult):
        handoff = handoff_for(request_id)
        if not data.text.strip() and not data.files:
            raise HTTPException(422, "Provide an answer, at least one artifact, or both.")
        files = tuple(upload.file() for upload in data.files)
        handoff.answer.set_result((data.text, files))
        return {"request_id": request_id, "accepted": True}

    @app.get("/requests/{request_id}/artifacts/{artifact_id}")
    async def download(request_id: str, artifact_id: str):
        file = job_for(request_id).artifacts.get(artifact_id)
        if file is None:
            raise HTTPException(404, "Artifact not found.")
        return file_response(file)

    @app.websocket("/ws/extension")
    async def extension_websocket(websocket: WebSocket):
        if not isinstance(bridge.provider, ExtensionWebSocketProvider):
            await websocket.accept()
            await websocket.close(code=4404, reason="Extension provider is not active.")
            return
        await bridge.provider.handle_websocket(websocket)

    return app
