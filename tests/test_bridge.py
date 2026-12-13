import asyncio
import base64
import hashlib
import json

import pytest
from fastapi.testclient import TestClient

from cwb.api import create_app
from cwb.manual import ManualProvider
from cwb.provider import MockProvider, ProviderError


class ControlledProvider(MockProvider):
    async def stream(self, request):
        prompt = request.message.prompt
        if prompt == "hold":
            yield "partial"
            await asyncio.Event().wait()
        elif prompt == "rate limit":
            raise ProviderError("rate_limit", "Try again later.", retry_after=3)
        elif prompt == "connection failure":
            raise ConnectionError
        else:
            async for item in super().stream(request):
                yield item


@pytest.fixture
def client():
    with TestClient(create_app(ControlledProvider(), max_concurrent=2), base_url="http://localhost") as http:
        yield http


def new(client):
    return client.post("/sessions").json()["session_id"]


def send(client, session_id, prompt, action="send", **data):
    response = client.post(f"/sessions/{session_id}/{action}", json={"prompt": prompt, **data})
    assert response.status_code == 202, response.text
    return f"/requests/{response.json()['request_id']}"


def events(client, path, after=0):
    response = client.get(f"{path}/events", headers={"Last-Event-ID": str(after)})
    assert response.status_code == 200
    return [
        json.loads(line.removeprefix("data: "))
        for line in response.text.splitlines()
        if line.startswith("data: ")
    ]


def test_concurrency_and_cancellation(client):
    first, second, third = (new(client) for _ in range(3))
    job1 = send(client, first, "hold")
    job2 = send(client, second, "hold")
    assert client.get(job1).json()["status"] == "running"
    assert client.get(job2).json()["status"] == "running"
    assert client.get(f"{job1}/result").status_code == 409

    busy = client.post(f"/sessions/{first}/send", json={"prompt": "other"})
    assert busy.status_code == 409
    limited = client.post(f"/sessions/{third}/send", json={"prompt": "other"})
    assert limited.status_code == 429
    assert limited.headers["Retry-After"] == "1"

    assert client.post(f"{job1}/cancel").json()["status"] == "cancelled"
    assert client.get(job2).json()["status"] == "running"
    assert events(client, job1)[-1]["status"] == "cancelled"
    assert client.get(f"{job1}/result").json()["text"] == "partial"
    assert client.post(f"{job1}/cancel").json()["status"] == "cancelled"

    job3 = send(client, third, "other")
    assert events(client, job3)[-1]["status"] == "completed"
    assert client.get(job2).json()["status"] == "running"
    assert client.post(f"{job2}/cancel").json()["status"] == "cancelled"
    assert client.post(f"/sessions/{first}/continue", json={"prompt": "follow-up"}).status_code == 409


def test_continuation_sse_replay_and_artifacts(client):
    first, second = new(client), new(client)
    data = bytes(range(256))
    job1 = send(client, first, "first", model="instant", context="private context", files=[
        {"name": "tệp.bin", "data": base64.b64encode(data).decode()},
    ])
    job2 = send(client, second, "independent", context="another context")

    full = events(client, job1)
    assert [event.get("status") for event in full if "status" in event] == ["queued", "running", "completed"]
    assert events(client, job1, after=2) == full[2:]
    assert events(client, job1, after=len(full)) == []
    assert events(client, job2)[-1]["status"] == "completed"

    result = client.get(f"{job1}/result").json()
    assert result["text"] == "".join(event.get("text", "") for event in full)
    assert result["model"] == "instant"
    artifacts = {item["name"]: item["id"] for item in result["artifacts"]}
    mock_result = client.get(f"{job1}/artifacts/{artifacts['mock-result.json']}").json()
    assert mock_result["files"][0]["sha256"] == hashlib.sha256(data).hexdigest()
    download = client.get(f"{job1}/artifacts/{artifacts['tệp.bin']}")
    assert download.content == data
    assert "UTF-8''t%E1%BB%87p.bin" in download.headers["Content-Disposition"]
    assert client.get(f"{job2}/artifacts/{artifacts['tệp.bin']}").status_code == 404

    continuation = send(client, first, "follow-up", action="continue")
    assert events(client, continuation)[-1]["status"] == "completed"
    reply = client.get(f"{continuation}/result").json()["text"]
    assert 'Previous prompts: ["first"]' in reply
    assert "independent" not in reply
    assert "private context" not in client.get(f"{job2}/result").json()["text"]


@pytest.mark.parametrize(("prompt", "code", "retry_after"), [
    ("hold", "timeout", None),
    ("rate limit", "rate_limit", 3),
    ("connection failure", "connection", None),
])
def test_provider_errors_are_per_request(client, prompt, code, retry_after):
    session = new(client)
    failed = send(client, session, prompt, timeout=0.2)
    independent = send(client, new(client), "independent")
    assert events(client, failed)[-1]["error"]["code"] == code
    error = client.get(f"{failed}/result").json()["error"]
    assert error["retry_after"] == retry_after
    assert events(client, independent)[-1]["status"] == "completed"
    retry = send(client, session, "retry")
    assert events(client, retry)[-1]["status"] == "completed"
    assert "Previous prompts" not in client.get(f"{retry}/result").json()["text"]


def test_validation_and_provider_capabilities(client):
    session = new(client)
    assert client.get("/doctor").json()["max_concurrent"] == 2
    for data in (
        {"prompt": "  "},
        {"prompt": "valid", "files": [{"name": "../file", "data": "dGVzdA=="}]},
        {"prompt": "valid", "files": [{"name": "file", "data": "malformed"}]},
        {"prompt": "valid", "model": "missing"},
    ):
        response = client.post(f"/sessions/{session}/send", json=data)
        assert response.status_code == 422
    assert client.get("/sessions").json() == [{"session_id": session, "turns": 0, "requests": []}]
    assert client.post("/sessions", headers={"Origin": "https://example.org"}).status_code == 403


def test_provider_without_files():
    class TextProvider:
        name = "text"
        models = ("default",)
        supports_files = False

        async def stream(self, request):
            yield request.message.prompt

    with TestClient(create_app(TextProvider()), base_url="http://localhost") as client:
        session = new(client)
        response = client.post(f"/sessions/{session}/send", json={
            "prompt": "valid",
            "files": [{"name": "example.txt", "data": ""}],
        })
        assert response.status_code == 422
        assert client.get("/doctor").json()["supports_files"] is False


def test_manual_handoff_routes_two_sessions_and_imports_files():
    with TestClient(create_app(ManualProvider()), base_url="http://localhost") as client:
        first, second = new(client), new(client)
        job1 = send(client, first, "first prompt", model="instant", context="first context", files=[
            {"name": "input.txt", "data": "aW5wdXQ="},
        ])
        job2 = send(client, second, "second prompt")
        packet = client.get(f"{job1}/handoff").json()
        assert packet["chat"] == "new"
        assert packet["requested_model"] == "instant"
        assert packet["session_id"] == first
        assert packet["prompt"] == "first prompt\n\nContext\nfirst context"
        assert client.get(f"{job2}/handoff").json()["prompt"] == "second prompt"
        assert client.get(f"{job1}/handoff/files/1").content == b"input"
        assert client.get(f"{job2}/handoff/files/1").status_code == 404
        assert client.post(f"{job1}/handoff", json={}).status_code == 422

        response = client.post(f"{job2}/handoff", json={"text": "second answer"})
        assert response.status_code == 202
        assert events(client, job2)[-1]["status"] == "completed"
        assert client.get(job1).json()["status"] == "running"
        assert client.post(f"{job1}/handoff", json={
            "text": "first answer",
            "files": [{"name": "answer.txt", "data": "b3V0cHV0"}],
        }).status_code == 202
        assert client.post(f"{job1}/handoff", json={"text": "duplicate"}).status_code == 409
        assert events(client, job1)[-2:] == [
            {"text": "first answer"}, {"status": "completed", "error": None},
        ]
        result = client.get(f"{job1}/result").json()
        artifact_id = result["artifacts"][0]["id"]
        assert client.get(f"{job1}/artifacts/{artifact_id}").content == b"output"

        follow = send(client, first, "next prompt", action="continue")
        assert client.get(f"{follow}/handoff").json()["chat"] == "continue"
        assert client.post(f"{follow}/cancel").json()["status"] == "cancelled"
        assert client.post(f"{follow}/handoff", json={"text": "late"}).status_code == 409


def test_manual_handoff_expires():
    provider = ManualProvider()
    with TestClient(create_app(provider), base_url="http://localhost") as client:
        job = send(client, new(client), "timeout", timeout=0.1)
        assert events(client, job)[-1]["error"]["code"] == "timeout"
        assert client.get(f"{job}/handoff").status_code == 409
        assert not provider.pending
