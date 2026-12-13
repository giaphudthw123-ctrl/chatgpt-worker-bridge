import asyncio
from collections.abc import AsyncGenerator
from dataclasses import dataclass

from .provider import File, ProviderError, Request


@dataclass(slots=True)
class Handoff:
    request: Request
    answer: asyncio.Future[tuple[str, tuple[File, ...]]]

    def view(self) -> dict:
        request = self.request
        message = request.message
        parts = [message.prompt]
        if message.context:
            parts.append(f"Context\n{message.context}")
        return {
            "request_id": request.request_id,
            "session_id": request.session_id,
            "requested_model": request.model,
            "chat": "continue" if request.history else "new",
            "prompt": "\n\n".join(parts),
            "files": [
                {"index": index, "name": file.name, "size": len(file.data)}
                for index, file in enumerate(message.files, start=1)
            ],
        }


class ManualProvider:
    name = "manual"
    models = ("default", "instant")
    supports_files = True

    def __init__(self):
        self.pending: dict[str, Handoff] = {}

    def get(self, request_id: str) -> Handoff:
        handoff = self.pending.get(request_id)
        if handoff is None or handoff.answer.done():
            raise ProviderError("handoff_closed", "This request is not waiting for a manual handoff.")
        return handoff

    async def stream(self, request: Request) -> AsyncGenerator[str | File, None]:
        answer = asyncio.get_running_loop().create_future()
        self.pending[request.request_id] = Handoff(request, answer)
        try:
            text, files = await answer
            if text:
                yield text
            for file in files:
                yield file
        finally:
            del self.pending[request.request_id]
