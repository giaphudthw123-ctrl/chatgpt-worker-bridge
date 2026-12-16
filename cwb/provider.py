import asyncio
import hashlib
import json
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True, slots=True)
class File:
    name: str
    data: bytes


@dataclass(frozen=True, slots=True)
class Message:
    prompt: str
    context: str
    files: tuple[File, ...]


@dataclass(frozen=True, slots=True)
class Turn:
    message: Message
    reply: str


@dataclass(frozen=True, slots=True)
class Request:
    session_id: str
    request_id: str
    model: str
    history: tuple[Turn, ...]
    message: Message


class ProviderError(Exception):
    def __init__(self, code: str, message: str, retry_after: int | None = None):
        super().__init__(message)
        self.code = code
        self.retry_after = retry_after


class Provider(Protocol):
    name: str
    models: tuple[str, ...]
    supports_files: bool

    def stream(self, request: Request) -> AsyncGenerator[str | File, None]: ...


class MockProvider:
    name = "mock"
    models = ("default", "instant")
    supports_files = True

    def status(self) -> dict[str, object]:
        return {
            "ready": True,
            "provider": self.name,
            "models": list(self.models),
        }

    async def stream(self, request: Request) -> AsyncGenerator[str | File, None]:
        message = request.message
        previous = [turn.message.prompt for turn in request.history]
        files = [
            {"name": file.name, "size": len(file.data), "sha256": hashlib.sha256(file.data).hexdigest()}
            for file in message.files
        ]
        sections = [f"[mock/{request.model}] {message.prompt}"]
        if message.context:
            sections.append(f"Context: {message.context}")
        if previous:
            sections.append(f"Previous prompts: {json.dumps(previous, ensure_ascii=False)}")
        if files:
            sections.append("Files: " + ", ".join(file["name"] for file in files))
        for section in sections:
            for start in range(0, len(section), 512):
                await asyncio.sleep(0.01)
                suffix = "\n" if start + 512 >= len(section) else ""
                yield section[start:start + 512] + suffix

        yield File("mock-result.json", json.dumps({
            "session_id": request.session_id,
            "request_id": request.request_id,
            "prompt": message.prompt,
            "context": message.context,
            "previous_prompts": previous,
            "files": files,
        }, ensure_ascii=False, indent=2).encode())
        for file in message.files:
            yield file
