import asyncio
import base64
import binascii
import json
from contextlib import asynccontextmanager
from typing import Annotated
from urllib.parse import quote

from fastapi import FastAPI, Header, HTTPException
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response, StreamingResponse
from pydantic import BaseModel, Field, field_validator
from starlette.middleware.trustedhost import TrustedHostMiddleware

from .bridge import TERMINAL, Bridge, Job, Session
from .manual import Handoff, ManualProvider
from .provider import File, Message, MockProvider, Provider, ProviderError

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


def create_app(provider: Provider | None = None, max_concurrent: int = 4) -> FastAPI:
    if max_concurrent < 1:
        raise ValueError("max_concurrent must be positive")
    bridge = Bridge(MockProvider() if provider is None else provider, max_concurrent)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        yield
        await bridge.close()

    app = FastAPI(title="ChatGPT Worker Bridge", version="0.1.0", lifespan=lifespan)
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=["localhost", "127.0.0.1"])

    @app.middleware("http")
    async def local_client_only(request, call_next):
        origin = request.headers.get("origin")
        accepted = f"{request.url.scheme}://{request.headers.get('host')}"
        if origin is not None and origin != accepted:
            return JSONResponse({"detail": "Cross-origin requests are disabled."}, status_code=403)
        return await call_next(request)

    @app.exception_handler(RequestValidationError)
    async def validation_error(_request, exc):
        errors = [
            {"loc": item["loc"], "msg": item["msg"], "type": item["type"]}
            for item in exc.errors()
        ]
        return JSONResponse({"detail": errors}, status_code=422)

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
        return {
            "status": "ok",
            "provider": bridge.provider.name,
            "models": bridge.provider.models,
            "supports_files": bridge.provider.supports_files,
            "manual_handoff": isinstance(bridge.provider, ManualProvider),
            "max_concurrent": bridge.max_concurrent,
        }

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

    return app
