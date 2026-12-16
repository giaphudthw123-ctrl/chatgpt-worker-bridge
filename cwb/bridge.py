import asyncio
import logging
from contextlib import aclosing
from dataclasses import dataclass, field
from uuid import uuid4

from .provider import File, Message, Provider, ProviderError, Request, Turn

logger = logging.getLogger(__name__)
TERMINAL = {"completed", "failed", "cancelled"}


@dataclass(slots=True)
class Job:
    request_id: str
    session_id: str
    model: str
    status: str = "queued"
    error: dict | None = None
    artifacts: dict[str, File] = field(default_factory=dict)
    events: list[tuple[str, dict]] = field(default_factory=list)
    changed: asyncio.Event = field(default_factory=asyncio.Event)
    reply: str = ""

    def emit(self, event: str, data: dict) -> None:
        self.events.append((event, data))
        self.changed.set()
        self.changed = asyncio.Event()

    def set_status(self, status: str) -> None:
        self.status = status
        self.emit("status", {"status": status, "error": self.error})

    def view(self) -> dict:
        return {
            "request_id": self.request_id,
            "session_id": self.session_id,
            "model": self.model,
            "status": self.status,
            "error": self.error,
        }

    def result(self) -> dict:
        return {
            **self.view(),
            "text": self.reply if self.status == "completed" else "".join(
                data["text"] for event, data in self.events if event == "delta"
            ),
            "artifacts": [
                {"id": artifact_id, "name": file.name, "size": len(file.data)}
                for artifact_id, file in self.artifacts.items()
            ],
        }


@dataclass(slots=True)
class Session:
    id: str = field(default_factory=lambda: uuid4().hex)
    history: list[Turn] = field(default_factory=list)
    request_ids: list[str] = field(default_factory=list)
    active: asyncio.Task | None = None

    def view(self) -> dict:
        return {"session_id": self.id, "turns": len(self.history), "requests": self.request_ids[:]}


class Bridge:
    def __init__(self, provider: Provider, max_concurrent: int):
        self.provider = provider
        self.max_concurrent = max_concurrent
        self.sessions: dict[str, Session] = {}
        self.jobs: dict[str, Job] = {}
        self.running: dict[str, asyncio.Task] = {}

    def new(self) -> Session:
        session = Session()
        self.sessions[session.id] = session
        return session

    def _supports_model(self, model: str) -> bool:
        hook = getattr(self.provider, "supports_model", None)
        if callable(hook):
            return bool(hook(model))
        return model in self.provider.models

    def submit(self, session: Session, message: Message, model: str, timeout: float) -> Job:
        if session.active and not session.active.done():
            raise ProviderError("session_busy", "This session already has an active request.")
        if len(self.running) >= self.max_concurrent:
            raise ProviderError("bridge_busy", "The bridge reached its concurrent request limit.", 1)
        if not self._supports_model(model):
            raise ProviderError("unsupported", f"Model preference {model!r} is unavailable.")
        if message.files and not self.provider.supports_files:
            raise ProviderError("unsupported", "This provider does not accept files.")

        request = Request(session.id, uuid4().hex, model, tuple(session.history), message)
        job = Job(request.request_id, session.id, model)
        job.set_status("queued")
        self.jobs[request.request_id] = job
        session.request_ids.append(request.request_id)
        task = asyncio.create_task(self.run(session, job, request, timeout))
        session.active = task
        self.running[request.request_id] = task
        task.add_done_callback(lambda _: self.running.pop(request.request_id, None))
        return job

    def remove_session(self, session_id: str) -> None:
        session = self.sessions.pop(session_id, None)
        if session is None:
            return
        for request_id in session.request_ids:
            task = self.running.get(request_id)
            if task is None or task.done():
                self.running.pop(request_id, None)
                self.jobs.pop(request_id, None)
            else:
                task.add_done_callback(lambda _, rid=request_id: self.jobs.pop(rid, None))

    async def run(self, session: Session, job: Job, request: Request, timeout: float) -> None:
        job.set_status("running")
        artifacts: dict[str, File] = {}
        chunks: list[str] = []
        try:
            async with asyncio.timeout(timeout) as deadline:
                async with aclosing(self.provider.stream(request)) as stream:
                    async for item in stream:
                        if job.status == "cancelled":
                            return
                        if isinstance(item, File):
                            artifacts[uuid4().hex] = item
                        else:
                            chunks.append(item)
                            job.emit("delta", {"text": item})
            if deadline.expired():
                raise TimeoutError
        except asyncio.CancelledError:
            self.mark_cancelled(job)
            raise
        except TimeoutError:
            self.fail(job, "timeout", "The provider did not finish before the deadline.")
        except ProviderError as exc:
            self.fail(job, exc.code, str(exc), exc.retry_after)
        except ConnectionError:
            self.fail(job, "connection", "The provider connection failed.")
        except Exception:
            logger.exception("Provider failure for request %s", job.request_id)
            self.fail(job, "provider_error", "The provider returned an unexpected error.")
        else:
            if job.status != "cancelled":
                job.reply = "".join(chunks)
                job.artifacts = artifacts
                session.history.append(Turn(request.message, job.reply))
                job.set_status("completed")
        finally:
            self.running.pop(request.request_id, None)

    def fail(self, job: Job, code: str, message: str, retry_after: int | None = None) -> None:
        if job.status != "cancelled":
            job.error = {"code": code, "message": message, "retry_after": retry_after}
            job.set_status("failed")

    def mark_cancelled(self, job: Job) -> None:
        if job.status not in TERMINAL:
            job.set_status("cancelled")

    def cancel(self, job: Job) -> None:
        if job.status not in TERMINAL:
            self.mark_cancelled(job)
            task = self.running.get(job.request_id)
            if task is not None:
                task.cancel()

    async def close(self) -> None:
        tasks = list(self.running.values())
        for request_id in list(self.running):
            self.cancel(self.jobs[request_id])
        await asyncio.gather(*tasks, return_exceptions=True)
        aclose = getattr(self.provider, "aclose", None)
        if callable(aclose):
            await aclose()
