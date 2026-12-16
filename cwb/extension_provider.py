import asyncio
import hmac
import json
import logging
import math
import time
from collections.abc import AsyncGenerator
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlparse
from uuid import uuid4

from fastapi import WebSocket, WebSocketDisconnect

from .config import Settings
from .provider import File, ProviderError, Request

logger = logging.getLogger(__name__)

VALID_PAGE_STATES = frozenset({"ready", "auth_required", "challenge_detected"})

AUTH_REQUIRED_MESSAGE = "ChatGPT login required in browser tab. Please sign in manually."
CHALLENGE_DETECTED_MESSAGE = "Anti-bot challenge detected in browser tab. Please complete it manually."


@dataclass(slots=True)
class ExtensionWorker:
    worker_id: str
    websocket: WebSocket
    extension_version: str = ""
    tab_url: str = ""
    models: tuple[str, ...] = ()
    page_state: str = "ready"
    welcomed: bool = False
    active_request_id: str | None = None
    last_pong: float = field(default_factory=time.monotonic)
    state_detail: str = ""
    pong_event: asyncio.Event = field(default_factory=asyncio.Event, repr=False)


class ExtensionHub:
    """Manages Chrome Extension WebSocket workers, heartbeats, and job routing."""

    def __init__(
        self,
        *,
        token: str = "",
        heartbeat_interval_s: float = 20.0,
        heartbeat_timeout_s: float = 10.0,
        queue_timeout_s: float = 30.0,
        default_models: tuple[str, ...] | list[str] = ("default", "gpt-4o", "gpt-4o-mini", "o3-mini"),
    ) -> None:
        self.token = token.strip()
        self.heartbeat_interval_s = max(0.05, float(heartbeat_interval_s))
        self.heartbeat_timeout_s = max(0.05, float(heartbeat_timeout_s))
        self.queue_timeout_s = max(0.05, float(queue_timeout_s))
        self.default_models: tuple[str, ...] = tuple(
            m.strip() for m in default_models if isinstance(m, str) and m.strip()
        ) or ("default",)

        self.workers: dict[str, ExtensionWorker] = {}
        self._job_queues: dict[str, asyncio.Queue[tuple[str, Any]]] = {}
        self._condition = asyncio.Condition()
        self._warned_no_token = False

    def _extract_token(self, websocket: WebSocket) -> str:
        auth_header = websocket.headers.get("authorization") or ""
        if auth_header.lower().startswith("bearer "):
            return auth_header[7:].strip()
        query_token = websocket.query_params.get("token")
        if query_token is not None:
            return query_token.strip()
        return ""

    def _is_origin_allowed(self, websocket: WebSocket) -> bool:
        origin = (websocket.headers.get("origin") or "").strip()
        if not origin:
            return True
        try:
            parsed = urlparse(origin)
            _ = parsed.port
        except ValueError:
            return False
        scheme = (parsed.scheme or "").lower()
        if scheme in {"chrome-extension", "moz-extension"}:
            return bool(parsed.netloc)
        if scheme in {"http", "https"}:
            if parsed.username is not None or parsed.password is not None:
                return False
            return parsed.hostname in {"localhost", "127.0.0.1", "::1"}
        return False

    def _is_authorized(self, websocket: WebSocket) -> bool:
        if not self.token:
            if not self._warned_no_token:
                self._warned_no_token = True
                logger.warning(
                    "CWB_EXTENSION_TOKEN is not set; allowing unauthenticated local extension connections."
                )
            return True
        provided = self._extract_token(websocket)
        if not provided:
            return False
        return hmac.compare_digest(provided.encode("utf-8"), self.token.encode("utf-8"))

    async def _send_json(self, websocket: WebSocket, payload: dict[str, Any]) -> bool:
        try:
            await websocket.send_text(json.dumps(payload, ensure_ascii=False))
            return True
        except Exception:
            return False

    async def _notify_all(self) -> None:
        async with self._condition:
            self._condition.notify_all()

    async def _heartbeat_loop(self, worker: ExtensionWorker) -> None:
        try:
            while True:
                await asyncio.sleep(self.heartbeat_interval_s)
                worker.pong_event.clear()
                ping_ts = time.time()
                sent = await self._send_json(worker.websocket, {"type": "ping", "ts": ping_ts})
                if not sent:
                    return
                try:
                    await asyncio.wait_for(worker.pong_event.wait(), timeout=self.heartbeat_timeout_s)
                except TimeoutError:
                    logger.warning("Extension worker %s heartbeat timed out; closing connection.", worker.worker_id)
                    try:
                        await worker.websocket.close(code=1001, reason="Heartbeat timeout")
                    except Exception:
                        pass
                    return
        except asyncio.CancelledError:
            raise

    def _fail_active_job(self, worker: ExtensionWorker, error: ProviderError) -> None:
        req_id = worker.active_request_id
        if req_id is None:
            return
        queue = self._job_queues.get(req_id)
        if queue is not None:
            queue.put_nowait(("error", error))

    async def handle_websocket(self, websocket: WebSocket) -> None:
        if not self._is_origin_allowed(websocket):
            await websocket.accept()
            await websocket.close(code=4403, reason="Forbidden origin")
            return
        if not self._is_authorized(websocket):
            await websocket.accept()
            await websocket.close(code=4401, reason="Unauthorized")
            return

        await websocket.accept()
        worker = ExtensionWorker(
            worker_id=f"ext-{uuid4().hex[:8]}",
            websocket=websocket,
            models=self.default_models,
            page_state="ready",
            welcomed=False,
            last_pong=time.monotonic(),
        )
        self.workers[worker.worker_id] = worker
        await self._notify_all()

        heartbeat_task = asyncio.create_task(self._heartbeat_loop(worker))
        try:
            while True:
                event = await websocket.receive()
                if event.get("type") == "websocket.disconnect":
                    break
                raw = event.get("text")
                if raw is None:
                    continue
                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    logger.warning("Ignoring invalid JSON from extension worker %s", worker.worker_id)
                    continue
                if not isinstance(msg, dict):
                    continue
                await self._handle_message(worker, msg)
        except WebSocketDisconnect:
            pass
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Extension worker %s connection error", worker.worker_id)
        finally:
            heartbeat_task.cancel()
            try:
                await heartbeat_task
            except (asyncio.CancelledError, Exception):
                pass

            if self.workers.get(worker.worker_id) is worker:
                self.workers.pop(worker.worker_id, None)

            if worker.active_request_id is not None:
                self._fail_active_job(
                    worker,
                    ProviderError("connection", "Extension worker disconnected during request."),
                )
                worker.active_request_id = None

            await self._notify_all()

    async def _handle_message(self, worker: ExtensionWorker, msg: dict[str, Any]) -> None:
        msg_type = str(msg.get("type") or "").strip().lower()

        if msg_type == "hello":
            new_id = str(msg.get("worker_id") or "").strip()
            if new_id and new_id != worker.worker_id:
                if self.workers.get(worker.worker_id) is worker:
                    self.workers.pop(worker.worker_id, None)
                previous = self.workers.get(new_id)
                worker.worker_id = new_id
                self.workers[new_id] = worker
                if previous is not None and previous is not worker:
                    self._fail_active_job(
                        previous,
                        ProviderError("connection", "Extension worker reconnected with same ID."),
                    )
                    try:
                        await previous.websocket.close(code=1000, reason="Replaced by new connection")
                    except Exception:
                        pass

            worker.extension_version = str(msg.get("extension_version") or "")
            worker.tab_url = str(msg.get("tab_url") or "")
            raw_models = msg.get("models")
            if isinstance(raw_models, list):
                cleaned = tuple(str(m).strip() for m in raw_models if str(m).strip())
                if cleaned:
                    worker.models = cleaned
            raw_state = str(msg.get("page_state") or "ready").strip().lower()
            worker.page_state = raw_state if raw_state in VALID_PAGE_STATES else "ready"
            worker.welcomed = True
            worker.last_pong = time.monotonic()

            if worker.page_state == "auth_required":
                self._fail_active_job(
                    worker,
                    ProviderError("auth_required", AUTH_REQUIRED_MESSAGE, retry_after=30),
                )
            elif worker.page_state == "challenge_detected":
                self._fail_active_job(
                    worker,
                    ProviderError("challenge_detected", CHALLENGE_DETECTED_MESSAGE, retry_after=30),
                )

            await self._send_json(
                worker.websocket,
                {
                    "type": "welcome",
                    "worker_id": worker.worker_id,
                    "heartbeat_interval_s": self.heartbeat_interval_s,
                },
            )
            await self._notify_all()
            return

        if msg_type == "pong":
            worker.last_pong = time.monotonic()
            worker.pong_event.set()
            return

        if msg_type == "state_changed":
            raw_state = str(msg.get("page_state") or "").strip().lower()
            if raw_state in VALID_PAGE_STATES:
                worker.page_state = raw_state
            worker.state_detail = str(msg.get("detail") or "")
            if worker.page_state == "auth_required":
                self._fail_active_job(
                    worker,
                    ProviderError(
                        "auth_required",
                        worker.state_detail or AUTH_REQUIRED_MESSAGE,
                        retry_after=30,
                    ),
                )
            elif worker.page_state == "challenge_detected":
                self._fail_active_job(
                    worker,
                    ProviderError(
                        "challenge_detected",
                        worker.state_detail or CHALLENGE_DETECTED_MESSAGE,
                        retry_after=30,
                    ),
                )
            await self._notify_all()
            return

        if msg_type == "job_started":
            return

        request_id = str(msg.get("request_id") or "")
        if not request_id:
            return
        if worker.active_request_id != request_id:
            return
        queue = self._job_queues.get(request_id)
        if queue is None:
            return

        if msg_type == "delta":
            queue.put_nowait(("delta", str(msg.get("text") or "")))
        elif msg_type == "completed":
            queue.put_nowait(("completed", str(msg.get("text") or "")))
        elif msg_type == "error":
            code = str(msg.get("code") or "provider_error").strip().lower()
            message = str(msg.get("message") or "Extension worker reported an error.")
            raw_retry = msg.get("retry_after")
            retry_after: int | None = None
            if (
                isinstance(raw_retry, (int, float))
                and not isinstance(raw_retry, bool)
                and math.isfinite(raw_retry)
                and raw_retry >= 0
            ):
                retry_after = int(raw_retry)
            if code == "auth_required":
                worker.page_state = "auth_required"
                if retry_after is None:
                    retry_after = 30
                await self._notify_all()
            elif code == "challenge_detected":
                worker.page_state = "challenge_detected"
                if retry_after is None:
                    retry_after = 30
                await self._notify_all()
            queue.put_nowait(("error", ProviderError(code, message, retry_after=retry_after)))

    def _select_worker_locked(self) -> ExtensionWorker | None:
        workers = list(self.workers.values())
        if not workers:
            raise ProviderError(
                "worker_unavailable",
                "No Chrome Extension worker is connected. Open ChatGPT Web with the CWB extension enabled.",
                retry_after=5,
            )

        ready_workers = [w for w in workers if w.welcomed and w.page_state == "ready"]
        if not ready_workers:
            if any(not w.welcomed for w in workers):
                return None
            states = {w.page_state for w in workers}
            if states == {"auth_required"}:
                raise ProviderError("auth_required", AUTH_REQUIRED_MESSAGE, retry_after=30)
            if states == {"challenge_detected"}:
                raise ProviderError("challenge_detected", CHALLENGE_DETECTED_MESSAGE, retry_after=30)
            if "challenge_detected" in states:
                raise ProviderError("challenge_detected", CHALLENGE_DETECTED_MESSAGE, retry_after=30)
            raise ProviderError("auth_required", AUTH_REQUIRED_MESSAGE, retry_after=30)

        for worker in ready_workers:
            if worker.active_request_id is None:
                return worker
        return None

    async def _acquire_worker(self, request_id: str) -> tuple[ExtensionWorker, asyncio.Queue[tuple[str, Any]]]:
        deadline = time.monotonic() + self.queue_timeout_s
        async with self._condition:
            while True:
                worker = self._select_worker_locked()
                if worker is not None:
                    worker.active_request_id = request_id
                    queue: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()
                    self._job_queues[request_id] = queue
                    return worker, queue

                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise ProviderError(
                        "worker_unavailable",
                        "All Chrome Extension workers are busy; queue wait timed out.",
                        retry_after=5,
                    )
                try:
                    await asyncio.wait_for(self._condition.wait(), timeout=remaining)
                except TimeoutError as exc:
                    raise ProviderError(
                        "worker_unavailable",
                        "All Chrome Extension workers are busy; queue wait timed out.",
                        retry_after=5,
                    ) from exc

    async def stream_job(self, request: Request) -> AsyncGenerator[str | File, None]:
        worker, queue = await self._acquire_worker(request.request_id)
        completed = False
        streamed_text = ""

        try:
            payload = {
                "type": "run_job",
                "request_id": request.request_id,
                "session_id": request.session_id,
                "model": request.model,
                "chat_mode": "continue" if request.history else "new",
                "prompt": request.message.prompt,
                "context": request.message.context,
            }
            sent = await self._send_json(worker.websocket, payload)
            if not sent:
                completed = True
                raise ProviderError("connection", "Failed to dispatch job to extension worker.")

            while True:
                kind, data = await queue.get()
                if kind == "delta":
                    if data:
                        streamed_text += data
                        yield data
                elif kind == "completed":
                    completed = True
                    final_text = str(data or "")
                    if final_text:
                        if not streamed_text:
                            yield final_text
                        elif final_text.startswith(streamed_text) and len(final_text) > len(streamed_text):
                            yield final_text[len(streamed_text):]
                    return
                elif kind == "error":
                    completed = True
                    if isinstance(data, ProviderError):
                        raise data
                    raise ProviderError("provider_error", str(data))
        finally:
            self._job_queues.pop(request.request_id, None)
            try:
                if not completed:
                    await self._send_json(
                        worker.websocket,
                        {"type": "cancel_job", "request_id": request.request_id},
                    )
            finally:
                if worker.active_request_id == request.request_id:
                    worker.active_request_id = None
                async with self._condition:
                    self._condition.notify_all()

    async def aclose(self) -> None:
        workers = list(self.workers.values())
        self.workers.clear()
        for worker in workers:
            self._fail_active_job(
                worker,
                ProviderError("connection", "Bridge is shutting down."),
            )
            worker.active_request_id = None
            try:
                await worker.websocket.close(code=1001, reason="Server shutting down")
            except Exception:
                pass
        await self._notify_all()


class ExtensionWebSocketProvider:
    """Provider backed by a local Chrome Extension connected over WS /ws/extension."""

    name = "extension"
    supports_files = False

    def __init__(
        self,
        *,
        token: str = "",
        heartbeat_interval_s: float = 20.0,
        heartbeat_timeout_s: float = 10.0,
        queue_timeout_s: float = 30.0,
        models: tuple[str, ...] | list[str] = ("default", "gpt-4o", "gpt-4o-mini", "o3-mini"),
    ) -> None:
        self.hub = ExtensionHub(
            token=token,
            heartbeat_interval_s=heartbeat_interval_s,
            heartbeat_timeout_s=heartbeat_timeout_s,
            queue_timeout_s=queue_timeout_s,
            default_models=models,
        )
        self.models: tuple[str, ...] = self.hub.default_models

    @classmethod
    def from_settings(cls, settings: Settings) -> "ExtensionWebSocketProvider":
        return cls(
            token=settings.extension_token,
            heartbeat_interval_s=settings.extension_heartbeat_interval_s,
            heartbeat_timeout_s=settings.extension_heartbeat_timeout_s,
            queue_timeout_s=settings.extension_queue_timeout_s,
            models=settings.extension_models or ("default", "gpt-4o", "gpt-4o-mini", "o3-mini"),
        )

    async def handle_websocket(self, websocket: WebSocket) -> None:
        await self.hub.handle_websocket(websocket)

    def _all_models(self) -> list[str]:
        seen: list[str] = []
        for model in self.models:
            if model and model not in seen:
                seen.append(model)
        for worker in self.hub.workers.values():
            for model in worker.models:
                if model and model not in seen:
                    seen.append(model)
        return seen

    def supports_model(self, model: str) -> bool:
        return bool(model and model in self._all_models())

    async def list_models(self) -> list[str]:
        return self._all_models()

    def status(self) -> dict[str, Any]:
        workers = list(self.hub.workers.values())
        ready_workers = sum(1 for w in workers if w.welcomed and w.page_state == "ready")
        busy_workers = sum(1 for w in workers if w.active_request_id is not None)
        auth_required_workers = sum(1 for w in workers if w.welcomed and w.page_state == "auth_required")
        challenge_detected_workers = sum(1 for w in workers if w.welcomed and w.page_state == "challenge_detected")
        return {
            "ready": ready_workers > 0,
            "provider": self.name,
            "connected_workers": len(workers),
            "ready_workers": ready_workers,
            "busy_workers": busy_workers,
            "auth_required_workers": auth_required_workers,
            "challenge_detected_workers": challenge_detected_workers,
            "workers": [
                {
                    "worker_id": w.worker_id,
                    "extension_version": w.extension_version,
                    "tab_url": w.tab_url,
                    "page_state": w.page_state,
                    "welcomed": w.welcomed,
                    "busy": w.active_request_id is not None,
                    "active_request_id": w.active_request_id,
                    "models": list(w.models),
                }
                for w in workers
            ],
        }

    async def stream(self, request: Request) -> AsyncGenerator[str | File, None]:
        async for chunk in self.hub.stream_job(request):
            yield chunk

    async def aclose(self) -> None:
        await self.hub.aclose()
