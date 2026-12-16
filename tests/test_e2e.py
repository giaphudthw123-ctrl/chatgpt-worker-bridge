from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import httpx
import pytest
import websockets
from websockets.exceptions import ConnectionClosedError

_EXACT_ENV_KEYS_TO_STRIP = {
    "HOST",
    "PORT",
    "PROVIDER",
    "MAX_CONCURRENT",
    "APP_ENV",
    "LOG_LEVEL",
    "LOG_FORMAT",
    "ALLOWED_HOSTS",
    "CORS_ORIGINS",
    "API_KEY",
    "AUTH_ALL_ENDPOINTS",
    "RATE_LIMIT_ENABLED",
    "RATE_LIMIT_WINDOW_MS",
    "RATE_LIMIT_MAX_REQUESTS",
    "DEFAULT_MODEL",
    "REQUEST_TIMEOUT_SECONDS",
    "MAX_RETRIES",
}

_ENV_PREFIXES_TO_STRIP = ("CWB_", "UPSTREAM_", "EXTENSION_")


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _sanitized_env(overrides: dict[str, str] | None = None) -> dict[str, str]:
    env: dict[str, str] = {}
    for key, value in os.environ.items():
        if key in _EXACT_ENV_KEYS_TO_STRIP or key.startswith(_ENV_PREFIXES_TO_STRIP):
            continue
        env[key] = value
    if overrides:
        env.update(overrides)
    return env


@contextmanager
def live_server(
    tmp_path: Path,
    *,
    provider: str = "mock",
    env_overrides: dict[str, str] | None = None,
    extra_args: list[str] | None = None,
    max_concurrent: int | None = None,
    timeout_s: float = 10.0,
) -> Iterator[str]:
    """Start a real `cwb serve` subprocess on an ephemeral loopback port and tear it down cleanly."""
    port = _free_port()
    empty_env = tmp_path / f"empty_{provider}_{port}.env"
    empty_env.write_text("", encoding="utf-8")
    log_path = tmp_path / f"cwb_{provider}_{port}.log"

    cmd = [
        sys.executable,
        "-m",
        "cwb.cli",
        "serve",
        "--provider",
        provider,
        "--host",
        "127.0.0.1",
        "--port",
        str(port),
        "--env-file",
        str(empty_env),
    ]
    if max_concurrent is not None:
        cmd.extend(["--max-concurrent", str(max_concurrent)])
    if extra_args:
        cmd.extend(extra_args)

    origin = f"http://127.0.0.1:{port}"
    log_f = log_path.open("w+", encoding="utf-8")
    proc = subprocess.Popen(
        cmd,
        cwd=str(tmp_path),
        env=_sanitized_env(env_overrides),
        stdout=log_f,
        stderr=subprocess.STDOUT,
    )
    try:
        deadline = time.monotonic() + timeout_s
        with httpx.Client(base_url=origin, trust_env=False, timeout=2.0) as client:
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    log_f.flush()
                    log_text = log_path.read_text(encoding="utf-8", errors="replace")
                    pytest.fail(
                        f"cwb serve --provider {provider} exited early (rc={proc.returncode}):\n{log_text}"
                    )
                try:
                    resp = client.get("/health")
                    if resp.status_code == 200:
                        break
                except httpx.HTTPError:
                    pass
                time.sleep(0.05)
            else:
                log_f.flush()
                log_text = log_path.read_text(encoding="utf-8", errors="replace")
                pytest.fail(f"cwb serve --provider {provider} did not become ready:\n{log_text}")
        yield origin
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        log_f.close()


def _parse_openai_sse(lines: list[str]) -> tuple[list[dict[str, Any]], bool]:
    chunks: list[dict[str, Any]] = []
    saw_done = False
    for line in lines:
        if not line.startswith("data: "):
            continue
        payload = line[6:].strip()
        if payload == "[DONE]":
            saw_done = True
            break
        chunks.append(json.loads(payload))
    return chunks, saw_done


def _parse_native_sse(text: str) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    current: dict[str, Any] = {}
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line:
            if current:
                events.append(current)
                current = {}
            continue
        if line.startswith("id: "):
            current["id"] = int(line[4:])
        elif line.startswith("event: "):
            current["event"] = line[7:]
        elif line.startswith("data: "):
            current["data"] = json.loads(line[6:])
    if current:
        events.append(current)
    return events


# ---------------------------------------------------------------------------
# 1. --provider mock live E2E tests
# ---------------------------------------------------------------------------


def test_e2e_mock_health_status_and_models(tmp_path: Path):
    with live_server(tmp_path, provider="mock") as base_url:
        with httpx.Client(base_url=base_url, trust_env=False, timeout=5.0) as client:
            health = client.get("/health", headers={"X-Request-ID": "e2e-req-123"})
            assert health.status_code == 200
            assert health.headers["x-request-id"] == "e2e-req-123"
            assert health.json() == {
                "status": "ok",
                "service": "chatgpt-worker-bridge",
                "version": "0.2.0",
            }

            health_auto = client.get("/health")
            assert health_auto.status_code == 200
            assert health_auto.headers.get("x-request-id")

            for path in ("/status", "/v1/status"):
                st = client.get(path)
                assert st.status_code == 200
                body = st.json()
                assert body["status"] == "ok"
                assert body["provider"] == "mock"
                assert body["ready"] is True
                assert body["active_jobs"] == 0
                assert body["provider_status"]["models"] == ["default", "instant"]

            models = client.get("/v1/models")
            assert models.status_code == 200
            models_body = models.json()
            assert models_body["object"] == "list"
            model_ids = {item["id"] for item in models_body["data"]}
            assert {"default", "instant"}.issubset(model_ids)

            one = client.get("/v1/models/default")
            assert one.status_code == 200
            assert one.json()["id"] == "default"
            assert one.json()["object"] == "model"

            missing = client.get("/v1/models/no-such-model")
            assert missing.status_code == 404
            err = missing.json()["error"]
            assert err["type"] == "invalid_request_error"
            assert err["code"] == "model_not_found"


def test_e2e_mock_chat_completions_non_stream_and_session_lifecycle(tmp_path: Path):
    with live_server(tmp_path, provider="mock") as base_url:
        with httpx.Client(base_url=base_url, trust_env=False, timeout=10.0) as client:
            # Ephemeral completion cleans up its session
            resp = client.post(
                "/v1/chat/completions",
                json={
                    "model": "default",
                    "stream": False,
                    "messages": [
                        {"role": "system", "content": "Be concise."},
                        {"role": "user", "content": "Hello live mock"},
                    ],
                },
            )
            assert resp.status_code == 200
            data = resp.json()
            assert data["id"].startswith("chatcmpl-")
            assert data["object"] == "chat.completion"
            content = data["choices"][0]["message"]["content"]
            assert data["choices"][0]["message"]["role"] == "assistant"
            assert data["choices"][0]["finish_reason"] == "stop"
            assert "[mock/default]" in content
            assert "Context:" in content
            assert "Hello live mock" in content
            usage = data["usage"]
            assert usage["prompt_tokens"] > 0
            assert usage["completion_tokens"] > 0
            assert usage["total_tokens"] == usage["prompt_tokens"] + usage["completion_tokens"]

            assert client.get("/sessions").json() == []

            # Persistent multi-turn session via X-CWB-Session-Id
            created = client.post("/sessions")
            assert created.status_code == 201
            session_id = created.json()["session_id"]

            turn1 = client.post(
                "/v1/chat/completions",
                headers={"X-CWB-Session-Id": session_id},
                json={
                    "model": "default",
                    "stream": False,
                    "messages": [{"role": "user", "content": "First turn"}],
                },
            )
            assert turn1.status_code == 200

            turn2 = client.post(
                "/v1/chat/completions",
                headers={"X-CWB-Session-Id": session_id},
                json={
                    "model": "default",
                    "stream": False,
                    "messages": [{"role": "user", "content": "Second turn"}],
                },
            )
            assert turn2.status_code == 200
            turn2_text = turn2.json()["choices"][0]["message"]["content"]
            assert "Previous prompts:" in turn2_text
            assert "First turn" in turn2_text

            sessions = client.get("/sessions").json()
            assert len(sessions) == 1
            assert sessions[0]["session_id"] == session_id
            assert sessions[0]["turns"] == 2

            # Unknown session -> 404
            unknown = client.post(
                "/v1/chat/completions",
                headers={"X-CWB-Session-Id": "does-not-exist"},
                json={
                    "model": "default",
                    "stream": False,
                    "messages": [{"role": "user", "content": "Hi"}],
                },
            )
            assert unknown.status_code == 404
            assert unknown.json()["error"]["code"] == "session_not_found"


def test_e2e_mock_chat_completions_sse_stream(tmp_path: Path):
    with live_server(tmp_path, provider="mock") as base_url:
        with httpx.Client(base_url=base_url, trust_env=False, timeout=10.0) as client:
            lines: list[str] = []
            with client.stream(
                "POST",
                "/v1/chat/completions",
                json={
                    "model": "default",
                    "stream": True,
                    "stream_options": {"include_usage": True},
                    "messages": [{"role": "user", "content": "Stream me"}],
                },
            ) as resp:
                assert resp.status_code == 200
                assert "text/event-stream" in resp.headers.get("content-type", "")
                for line in resp.iter_lines():
                    if line:
                        lines.append(line)

            chunks, saw_done = _parse_openai_sse(lines)
            assert saw_done is True
            assert len(chunks) >= 3
            assert chunks[0]["object"] == "chat.completion.chunk"
            assert chunks[0]["choices"][0]["delta"]["role"] == "assistant"

            assembled = "".join(
                c["choices"][0]["delta"].get("content", "")
                for c in chunks
                if c.get("choices")
            )
            assert "[mock/default]" in assembled
            assert "Stream me" in assembled

            finish_chunks = [c for c in chunks if c.get("choices") and c["choices"][0].get("finish_reason") == "stop"]
            assert len(finish_chunks) == 1

            usage_chunks = [c for c in chunks if c.get("choices") == [] and c.get("usage")]
            assert len(usage_chunks) == 1
            usage = usage_chunks[0]["usage"]
            assert usage["total_tokens"] == usage["prompt_tokens"] + usage["completion_tokens"]

            assert client.get("/sessions").json() == []


def test_e2e_mock_bearer_auth(tmp_path: Path):
    with live_server(tmp_path, provider="mock", env_overrides={"API_KEY": "e2e-secret"}) as base_url:
        with httpx.Client(base_url=base_url, trust_env=False, timeout=5.0) as client:
            assert client.get("/health").status_code == 200

            for method, path, payload in (
                ("GET", "/v1/models", None),
                ("GET", "/v1/status", None),
                (
                    "POST",
                    "/v1/chat/completions",
                    {"model": "default", "messages": [{"role": "user", "content": "hi"}]},
                ),
            ):
                no_auth = client.request(method, path, json=payload)
                assert no_auth.status_code == 401
                assert no_auth.json()["error"]["code"] == "invalid_api_key"

                wrong_auth = client.request(
                    method,
                    path,
                    json=payload,
                    headers={"Authorization": "Bearer wrong-secret"},
                )
                assert wrong_auth.status_code == 401
                assert wrong_auth.json()["error"]["code"] == "invalid_api_key"

                ok = client.request(
                    method,
                    path,
                    json=payload,
                    headers={"Authorization": "Bearer e2e-secret"},
                )
                assert ok.status_code == 200


def test_e2e_mock_rate_limiting(tmp_path: Path):
    env = {
        "RATE_LIMIT_ENABLED": "true",
        "RATE_LIMIT_WINDOW_MS": "5000",
        "RATE_LIMIT_MAX_REQUESTS": "3",
    }
    with live_server(tmp_path, provider="mock", env_overrides=env) as base_url:
        with httpx.Client(base_url=base_url, trust_env=False, timeout=5.0) as client:
            for expected_remaining in ("2", "1", "0"):
                resp = client.get("/v1/models")
                assert resp.status_code == 200
                assert resp.headers["x-ratelimit-limit"] == "3"
                assert resp.headers["x-ratelimit-remaining"] == expected_remaining

            limited = client.get("/v1/models")
            assert limited.status_code == 429
            assert int(limited.headers["retry-after"]) >= 1
            assert limited.headers["x-ratelimit-limit"] == "3"
            assert limited.headers["x-ratelimit-remaining"] == "0"
            assert limited.json()["error"]["code"] == "rate_limit_exceeded"

            # /health stays exempt even when rate-limited
            assert client.get("/health").status_code == 200


def test_e2e_mock_cors_and_host_headers(tmp_path: Path):
    with live_server(tmp_path, provider="mock") as base_url:
        with httpx.Client(base_url=base_url, trust_env=False, timeout=5.0) as client:
            cross_origin = client.get("/v1/models", headers={"Origin": "https://evil.example"})
            assert cross_origin.status_code == 403

            bad_host = client.get("/v1/models", headers={"Host": "evil.example"})
            assert bad_host.status_code == 400

    env = {
        "CORS_ORIGINS": "https://app.example.com",
        "ALLOWED_HOSTS": "localhost,127.0.0.1,bridge.local",
    }
    with live_server(tmp_path, provider="mock", env_overrides=env) as base_url:
        with httpx.Client(base_url=base_url, trust_env=False, timeout=5.0) as client:
            preflight = client.options(
                "/v1/chat/completions",
                headers={
                    "Origin": "https://app.example.com",
                    "Access-Control-Request-Method": "POST",
                },
            )
            assert preflight.status_code == 200
            assert preflight.headers.get("access-control-allow-origin") == "https://app.example.com"

            disallowed = client.get("/v1/models", headers={"Origin": "https://other.example.com"})
            assert disallowed.status_code == 200
            assert "access-control-allow-origin" not in disallowed.headers

            allowed_host = client.get("/v1/models", headers={"Host": "bridge.local"})
            assert allowed_host.status_code == 200

            untrusted_host = client.get("/v1/models", headers={"Host": "untrusted.example"})
            assert untrusted_host.status_code == 400


def test_e2e_mock_native_routes_and_mcp_stdio(tmp_path: Path):
    # Native CWB routes on default mock server
    with live_server(tmp_path, provider="mock") as base_url:
        with httpx.Client(base_url=base_url, trust_env=False, timeout=10.0) as client:
            doc = client.get("/doctor")
            assert doc.status_code == 200
            assert doc.json()["provider"] == "mock"

            sess = client.post("/sessions")
            assert sess.status_code == 201
            session_id = sess.json()["session_id"]

            sent = client.post(f"/sessions/{session_id}/send", json={"prompt": "Native ping"})
            assert sent.status_code == 202
            req_id = sent.json()["request_id"]

            events_resp = client.get(f"/requests/{req_id}/events")
            assert events_resp.status_code == 200
            events = _parse_native_sse(events_resp.text)
            assert any(e.get("event") == "delta" for e in events)
            assert events[-1]["event"] == "status"
            assert events[-1]["data"]["status"] == "completed"

            res = client.get(f"/requests/{req_id}/result")
            assert res.status_code == 200
            assert "Native ping" in res.json()["text"]

    # cwb-mcp stdio client talking to live mock server with API_KEY + AUTH_ALL_ENDPOINTS=true
    pytest.importorskip("mcp")
    from mcp import ClientSession, StdioServerParameters
    from mcp.client.stdio import stdio_client

    env = {"API_KEY": "mcp-secret", "AUTH_ALL_ENDPOINTS": "true"}
    with live_server(tmp_path, provider="mock", env_overrides=env) as base_url:
        async def _verify_mcp():
            # 1) Without CWB_API_KEY -> 401 error surfaced by tool
            no_key_params = StdioServerParameters(
                command=sys.executable,
                args=["-m", "cwb.mcp_server"],
                env=_sanitized_env({"CWB_URL": base_url}),
            )
            async with stdio_client(no_key_params) as (r, w), ClientSession(r, w) as session:
                await session.initialize()
                failed = await session.call_tool("doctor", {})
                assert failed.isError
                assert "401" in failed.content[0].text

            # 2) With CWB_API_KEY -> full round-trip
            auth_params = StdioServerParameters(
                command=sys.executable,
                args=["-m", "cwb.mcp_server"],
                env=_sanitized_env({"CWB_URL": base_url, "CWB_API_KEY": "mcp-secret"}),
            )
            async with stdio_client(auth_params) as (r, w), ClientSession(r, w) as session:
                await session.initialize()
                tools = await session.list_tools()
                assert {t.name for t in tools.tools} == {
                    "doctor",
                    "new_session",
                    "list_sessions",
                    "send_prompt",
                    "continue_session",
                    "request_status",
                    "request_result",
                    "cancel_request",
                    "manual_handoff",
                }

                async def call(name: str, **params: Any) -> dict[str, Any]:
                    out = await session.call_tool(name, params)
                    assert not out.isError, out.content
                    assert out.structuredContent is not None
                    return out.structuredContent

                assert (await call("doctor"))["provider"] == "mock"
                sid = (await call("new_session"))["session_id"]
                rid = (await call("send_prompt", session_id=sid, prompt="MCP E2E"))["request_id"]

                for _ in range(40):
                    st = await call("request_status", request_id=rid)
                    if st["status"] == "completed":
                        break
                    await asyncio.sleep(0.05)
                else:
                    pytest.fail("MCP mock request did not complete in time")

                result = await call("request_result", request_id=rid)
                assert "MCP E2E" in result["text"]

        async def _run():
            async with asyncio.timeout(20):
                await _verify_mcp()

        asyncio.run(_run())


# ---------------------------------------------------------------------------
# 2. --provider manual live E2E test
# ---------------------------------------------------------------------------


def test_e2e_manual_handoff_and_live_events_sse(tmp_path: Path):
    with live_server(tmp_path, provider="manual") as base_url:
        async def _run():
            async with httpx.AsyncClient(base_url=base_url, trust_env=False, timeout=10.0) as client:
                st = await client.get("/v1/status")
                assert st.status_code == 200
                st_body = st.json()
                assert st_body["provider"] == "manual"
                assert st_body["ready"] is True
                assert st_body["active_jobs"] == 0

                doc = await client.get("/doctor")
                assert doc.status_code == 200
                assert doc.json()["manual_handoff"] is True

                sess = await client.post("/sessions")
                assert sess.status_code == 201
                session_id = sess.json()["session_id"]

                sent = await client.post(
                    f"/sessions/{session_id}/send",
                    json={"prompt": "Manual E2E", "context": "ctx", "model": "instant"},
                )
                assert sent.status_code == 202
                req_id = sent.json()["request_id"]

                # Wait briefly for job to enter running state
                for _ in range(20):
                    active = (await client.get("/v1/status")).json()["active_jobs"]
                    if active == 1:
                        break
                    await asyncio.sleep(0.05)
                assert (await client.get("/v1/status")).json()["active_jobs"] == 1
                assert (await client.get(f"/requests/{req_id}/result")).status_code == 409

                handoff = await client.get(f"/requests/{req_id}/handoff")
                assert handoff.status_code == 200
                h_body = handoff.json()
                assert h_body["chat"] == "new"
                assert h_body["requested_model"] == "instant"
                assert h_body["prompt"] == "Manual E2E\n\nContext\nctx"

                # Open live SSE stream concurrently with handoff completion
                stream_ready = asyncio.Event()
                collected_raw: list[str] = []

                async def _consume_sse():
                    async with client.stream("GET", f"/requests/{req_id}/events") as sse_resp:
                        assert sse_resp.status_code == 200
                        stream_ready.set()
                        async for line in sse_resp.aiter_lines():
                            collected_raw.append(line)

                sse_task = asyncio.create_task(_consume_sse())
                await asyncio.wait_for(stream_ready.wait(), timeout=5.0)
                await asyncio.sleep(0.05)

                complete = await client.post(
                    f"/requests/{req_id}/handoff",
                    json={"text": "Approved answer"},
                )
                assert complete.status_code == 202
                await asyncio.wait_for(sse_task, timeout=5.0)

                events = _parse_native_sse("\n".join(collected_raw))
                statuses = [e["data"]["status"] for e in events if e.get("event") == "status"]
                assert "queued" in statuses
                assert "running" in statuses
                assert "completed" in statuses
                deltas = [e["data"]["text"] for e in events if e.get("event") == "delta"]
                assert deltas == ["Approved answer"]

                # Duplicate handoff -> 409
                dup = await client.post(f"/requests/{req_id}/handoff", json={"text": "Duplicate"})
                assert dup.status_code == 409

                res = await client.get(f"/requests/{req_id}/result")
                assert res.status_code == 200
                assert res.json()["text"] == "Approved answer"
                assert res.json()["status"] == "completed"

                assert (await client.get("/v1/status")).json()["active_jobs"] == 0

                # Last-Event-ID replay
                replay = await client.get(
                    f"/requests/{req_id}/events",
                    headers={"Last-Event-ID": "2"},
                )
                assert replay.status_code == 200
                replayed_events = _parse_native_sse(replay.text)
                assert replayed_events
                assert all(e["id"] > 2 for e in replayed_events)
                assert replayed_events[-1]["data"]["status"] == "completed"

        asyncio.run(_run())


# ---------------------------------------------------------------------------
# 3. --provider openai live E2E tests (mock upstream ThreadingHTTPServer)
# ---------------------------------------------------------------------------


@contextmanager
def _mock_openai_upstream() -> Iterator[tuple[int, dict[str, Any]]]:
    state: dict[str, Any] = {
        "fail_503_remaining": 0,
        "attempts": 0,
        "last_auth": "",
        "last_models_auth": "",
        "last_body": None,
        "lock": threading.Lock(),
    }

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _write_json(self, status: int, payload: dict[str, Any], extra_headers: dict[str, str] | None = None):
            raw = json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            for k, v in (extra_headers or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):  # noqa: N802
            if self.path == "/v1/models":
                with state["lock"]:
                    state["last_models_auth"] = self.headers.get("Authorization", "")
                self._write_json(
                    200,
                    {
                        "object": "list",
                        "data": [
                            {"id": "mock-gpt-4o", "object": "model"},
                            {"id": "mock-fast", "object": "model"},
                        ],
                    },
                )
                return
            self._write_json(404, {"error": {"message": "not found"}})

        def do_POST(self):  # noqa: N802
            if self.path != "/v1/chat/completions":
                self._write_json(404, {"error": {"message": "not found"}})
                return

            length = int(self.headers.get("Content-Length", "0"))
            raw_body = self.rfile.read(length)
            body = json.loads(raw_body.decode("utf-8"))
            auth = self.headers.get("Authorization", "")

            with state["lock"]:
                state["attempts"] += 1
                state["last_auth"] = auth
                state["last_body"] = body
                fail_503 = state["fail_503_remaining"] > 0
                if fail_503:
                    state["fail_503_remaining"] -= 1

            if fail_503:
                self._write_json(
                    503,
                    {"error": {"message": "upstream overloaded"}},
                    extra_headers={"Retry-After": "0"},
                )
                return

            model = body.get("model", "")
            if model == "err-401":
                self._write_json(401, {"error": {"message": "bad upstream key"}})
                return
            if model == "err-404":
                self._write_json(404, {"error": {"message": "no such model"}})
                return
            if model == "err-400":
                self._write_json(400, {"error": {"message": "bad upstream payload"}})
                return
            if model == "err-429-long":
                self._write_json(
                    429,
                    {"error": {"message": "quota exceeded"}},
                    extra_headers={"Retry-After": "86400"},
                )
                return
            if model == "mock-json-fallback":
                self._write_json(
                    200,
                    {
                        "id": "up-json-1",
                        "object": "chat.completion",
                        "choices": [
                            {
                                "index": 0,
                                "message": {"role": "assistant", "content": "json-fallback-ok"},
                                "finish_reason": "stop",
                            }
                        ],
                    },
                )
                return

            # Default SSE response
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            frames = [
                f"data: {json.dumps({'choices': [{'delta': {'content': f'Hello from {model}: '}}]})}\n\n",
                f"data: {json.dumps({'choices': [{'delta': {'content': 'upstream ok'}}]})}\n\n",
                "data: [DONE]\n\n",
            ]
            for frame in frames:
                self.wfile.write(frame.encode("utf-8"))
                self.wfile.flush()

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = int(server.server_address[1])
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield port, state
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_e2e_openai_upstream_full_flow(tmp_path: Path):
    with _mock_openai_upstream() as (mock_port, state):
        env = {
            "UPSTREAM_BASE_URL": f"http://127.0.0.1:{mock_port}/v1",
            "UPSTREAM_API_KEY": "sk-e2e-upstream",
            "UPSTREAM_DEFAULT_MODEL": "mock-gpt-4o",
            "UPSTREAM_MODEL_MAP": "fast=mock-fast",
            "UPSTREAM_MAX_RETRIES": "3",
            "UPSTREAM_RETRY_BASE_SECONDS": "0.05",
        }
        with live_server(tmp_path, provider="openai", env_overrides=env) as base_url:
            with httpx.Client(base_url=base_url, trust_env=False, timeout=10.0) as client:
                # 1. /v1/models & /v1/models/{id}
                models = client.get("/v1/models")
                assert models.status_code == 200
                model_ids = [item["id"] for item in models.json()["data"]]
                assert "mock-gpt-4o" in model_ids
                assert "mock-fast" in model_ids
                assert state["last_models_auth"] == "Bearer sk-e2e-upstream"

                missing = client.get("/v1/models/nonexistent")
                assert missing.status_code == 404
                assert missing.json()["error"]["code"] == "model_not_found"

                # 2. Non-stream + model map
                non_stream = client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "fast",
                        "stream": False,
                        "messages": [{"role": "user", "content": "mapped"}],
                    },
                )
                assert non_stream.status_code == 200
                ns_body = non_stream.json()
                assert ns_body["choices"][0]["message"]["content"] == "Hello from mock-fast: upstream ok"
                assert ns_body["usage"]["total_tokens"] > 0
                assert state["last_auth"] == "Bearer sk-e2e-upstream"
                assert state["last_body"]["model"] == "mock-fast"

                # 3. SSE stream with include_usage + [DONE]
                lines: list[str] = []
                with client.stream(
                    "POST",
                    "/v1/chat/completions",
                    json={
                        "model": "default",
                        "stream": True,
                        "stream_options": {"include_usage": True},
                        "messages": [{"role": "user", "content": "stream upstream"}],
                    },
                ) as resp:
                    assert resp.status_code == 200
                    assert "text/event-stream" in resp.headers.get("content-type", "")
                    for line in resp.iter_lines():
                        if line:
                            lines.append(line)
                chunks, saw_done = _parse_openai_sse(lines)
                assert saw_done is True
                text = "".join(
                    c["choices"][0]["delta"].get("content", "")
                    for c in chunks
                    if c.get("choices")
                )
                assert text == "Hello from mock-gpt-4o: upstream ok"
                assert any(c.get("choices") == [] and c.get("usage") for c in chunks)

                # 4. JSON upstream fallback
                fallback = client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "mock-json-fallback",
                        "stream": False,
                        "messages": [{"role": "user", "content": "json fallback"}],
                    },
                )
                assert fallback.status_code == 200
                assert fallback.json()["choices"][0]["message"]["content"] == "json-fallback-ok"

                # 5. Pre-first-token retry on 503 + Retry-After
                with state["lock"]:
                    state["fail_503_remaining"] = 1
                    state["attempts"] = 0
                retried = client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "default",
                        "stream": False,
                        "messages": [{"role": "user", "content": "retry me"}],
                    },
                )
                assert retried.status_code == 200
                assert retried.json()["choices"][0]["message"]["content"] == "Hello from mock-gpt-4o: upstream ok"
                assert state["attempts"] == 2

                # 6. Error mapping (401, 404, 400, 429)
                r401 = client.post(
                    "/v1/chat/completions",
                    json={"model": "err-401", "stream": False, "messages": [{"role": "user", "content": "x"}]},
                )
                assert r401.status_code == 502
                assert r401.json()["error"]["code"] == "upstream_auth_error"

                r404 = client.post(
                    "/v1/chat/completions",
                    json={"model": "err-404", "stream": False, "messages": [{"role": "user", "content": "x"}]},
                )
                assert r404.status_code == 404
                assert r404.json()["error"]["code"] == "model_not_found"

                r400 = client.post(
                    "/v1/chat/completions",
                    json={"model": "err-400", "stream": False, "messages": [{"role": "user", "content": "x"}]},
                )
                assert r400.status_code == 400
                assert r400.json()["error"]["code"] == "invalid_request"

                r429 = client.post(
                    "/v1/chat/completions",
                    json={"model": "err-429-long", "stream": False, "messages": [{"role": "user", "content": "x"}]},
                )
                assert r429.status_code == 429
                assert r429.headers.get("retry-after") == "86400"
                assert r429.json()["error"]["code"] == "rate_limit_exceeded"


# ---------------------------------------------------------------------------
# 4. --provider extension live E2E tests (real websockets client)
# ---------------------------------------------------------------------------


async def _recv_non_ping(ws: Any, timeout: float = 5.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Timed out waiting for non-ping WebSocket message")
        raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
        msg = json.loads(raw)
        if msg.get("type") == "ping":
            await ws.send(json.dumps({"type": "pong", "ts": msg.get("ts")}))
            continue
        return msg


async def _poll_status(client: httpx.AsyncClient, predicate: Any, timeout: float = 5.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    last: dict[str, Any] = {}
    while time.monotonic() < deadline:
        resp = await client.get("/v1/status")
        assert resp.status_code == 200
        last = resp.json()
        if predicate(last):
            return last
        await asyncio.sleep(0.05)
    raise AssertionError(f"Status predicate not met within {timeout}s; last={last}")


def test_e2e_extension_ws_auth_heartbeat_streaming_cancel_and_pause(tmp_path: Path):
    env = {
        "EXTENSION_TOKEN": "e2e-ext-secret",
        "EXTENSION_HEARTBEAT_INTERVAL_S": "1",
        "EXTENSION_HEARTBEAT_TIMEOUT_S": "2",
        "EXTENSION_QUEUE_TIMEOUT_S": "2",
    }
    with live_server(tmp_path, provider="extension", env_overrides=env) as base_url:
        ws_base = base_url.replace("http://", "ws://", 1) + "/ws/extension"

        async def _run():
            # 1. Auth & origin rejections (4401, 4403)
            async with websockets.connect(ws_base, proxy=None) as ws_no_tok:
                with pytest.raises(ConnectionClosedError) as exc_info:
                    await asyncio.wait_for(ws_no_tok.recv(), timeout=3.0)
                assert exc_info.value.rcvd is not None
                assert exc_info.value.rcvd.code == 4401

            async with websockets.connect(f"{ws_base}?token=wrong", proxy=None) as ws_bad_tok:
                with pytest.raises(ConnectionClosedError) as exc_info:
                    await asyncio.wait_for(ws_bad_tok.recv(), timeout=3.0)
                assert exc_info.value.rcvd is not None
                assert exc_info.value.rcvd.code == 4401

            async with websockets.connect(
                f"{ws_base}?token=e2e-ext-secret",
                origin="https://evil.example.com",
                proxy=None,
            ) as ws_evil:
                with pytest.raises(ConnectionClosedError) as exc_info:
                    await asyncio.wait_for(ws_evil.recv(), timeout=3.0)
                assert exc_info.value.rcvd is not None
                assert exc_info.value.rcvd.code == 4403

            # 2. Valid connection: hello -> welcome, real ping -> pong, status ready
            async with (
                websockets.connect(
                    ws_base,
                    origin="chrome-extension://abcdefghijklmnop",
                    additional_headers={"Authorization": "Bearer e2e-ext-secret"},
                    proxy=None,
                ) as ws,
                httpx.AsyncClient(base_url=base_url, trust_env=False, timeout=10.0) as client,
            ):
                await ws.send(
                    json.dumps(
                        {
                            "type": "hello",
                            "worker_id": "e2e-w1",
                            "page_state": "ready",
                            "models": ["default", "gpt-4o"],
                        }
                    )
                )
                welcome = json.loads(await asyncio.wait_for(ws.recv(), timeout=3.0))
                assert welcome["type"] == "welcome"
                assert welcome["worker_id"] == "e2e-w1"
                assert welcome["heartbeat_interval_s"] == 1.0

                # Wait for real heartbeat ping (~1s) and reply pong
                ping_msg = json.loads(await asyncio.wait_for(ws.recv(), timeout=3.0))
                assert ping_msg["type"] == "ping"
                await ws.send(json.dumps({"type": "pong", "ts": ping_msg.get("ts")}))

                st = await _poll_status(
                    client,
                    lambda b: b["ready"] is True and b["provider_status"]["ready_workers"] == 1,
                )
                assert st["provider"] == "extension"

                # 3a. Non-stream /v1/chat/completions
                req_task = asyncio.create_task(
                    client.post(
                        "/v1/chat/completions",
                        json={
                            "model": "gpt-4o",
                            "stream": False,
                            "messages": [{"role": "user", "content": "Say hi"}],
                        },
                    )
                )
                job = await _recv_non_ping(ws, timeout=5.0)
                assert job["type"] == "run_job"
                req_id = job["request_id"]
                await ws.send(json.dumps({"type": "job_started", "request_id": req_id}))
                await ws.send(json.dumps({"type": "delta", "request_id": req_id, "text": "Hi "}))
                await ws.send(json.dumps({"type": "delta", "request_id": req_id, "text": "there"}))
                await ws.send(json.dumps({"type": "completed", "request_id": req_id, "text": "Hi there!"}))

                ns_resp = await asyncio.wait_for(req_task, timeout=5.0)
                assert ns_resp.status_code == 200
                assert ns_resp.json()["choices"][0]["message"]["content"] == "Hi there!"

                # 3b. SSE stream /v1/chat/completions
                async def _stream_request() -> list[str]:
                    out: list[str] = []
                    async with client.stream(
                        "POST",
                        "/v1/chat/completions",
                        json={
                            "model": "gpt-4o",
                            "stream": True,
                            "stream_options": {"include_usage": True},
                            "messages": [{"role": "user", "content": "Stream ext"}],
                        },
                    ) as resp:
                        assert resp.status_code == 200
                        assert "text/event-stream" in resp.headers.get("content-type", "")
                        async for line in resp.aiter_lines():
                            if line:
                                out.append(line)
                    return out

                stream_task = asyncio.create_task(_stream_request())
                job2 = await _recv_non_ping(ws, timeout=5.0)
                assert job2["type"] == "run_job"
                req_id2 = job2["request_id"]
                await ws.send(json.dumps({"type": "delta", "request_id": req_id2, "text": "A"}))
                await ws.send(json.dumps({"type": "delta", "request_id": req_id2, "text": "B"}))
                await ws.send(json.dumps({"type": "completed", "request_id": req_id2, "text": "AB"}))

                sse_lines = await asyncio.wait_for(stream_task, timeout=5.0)
                chunks, saw_done = _parse_openai_sse(sse_lines)
                assert saw_done is True
                assembled = "".join(
                    c["choices"][0]["delta"].get("content", "")
                    for c in chunks
                    if c.get("choices")
                )
                assert assembled == "AB"
                assert any(c.get("choices") == [] and c.get("usage") for c in chunks)

                # 4. Client TCP disconnect -> cancel_job
                async def _disconnect_after_first_chunk():
                    async with client.stream(
                        "POST",
                        "/v1/chat/completions",
                        json={
                            "model": "gpt-4o",
                            "stream": True,
                            "messages": [{"role": "user", "content": "long generation"}],
                        },
                    ) as resp:
                        assert resp.status_code == 200
                        async for line in resp.aiter_lines():
                            if line.startswith("data: ") and "first-chunk" in line:
                                break

                disc_task = asyncio.create_task(_disconnect_after_first_chunk())
                job3 = await _recv_non_ping(ws, timeout=5.0)
                assert job3["type"] == "run_job"
                req_id3 = job3["request_id"]
                await ws.send(json.dumps({"type": "delta", "request_id": req_id3, "text": "first-chunk"}))

                await asyncio.wait_for(disc_task, timeout=5.0)
                cancel_msg = await _recv_non_ping(ws, timeout=4.0)
                assert cancel_msg["type"] == "cancel_job"
                assert cancel_msg["request_id"] == req_id3

                await _poll_status(
                    client,
                    lambda b: b["provider_status"]["busy_workers"] == 0,
                    timeout=5.0,
                )

                # 5. Human-in-the-loop pause: auth_required & challenge_detected -> 503 + Retry-After: 30
                await ws.send(
                    json.dumps(
                        {
                            "type": "state_changed",
                            "page_state": "auth_required",
                            "detail": "Sign in required",
                        }
                    )
                )
                await _poll_status(
                    client,
                    lambda b: b["provider_status"]["auth_required_workers"] == 1,
                )
                paused_auth = await client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "gpt-4o",
                        "stream": False,
                        "messages": [{"role": "user", "content": "hi"}],
                    },
                )
                assert paused_auth.status_code == 503
                assert paused_auth.headers.get("retry-after") == "30"
                assert paused_auth.json()["error"]["code"] == "auth_required"

                await ws.send(
                    json.dumps(
                        {
                            "type": "state_changed",
                            "page_state": "challenge_detected",
                            "detail": "Turnstile",
                        }
                    )
                )
                await _poll_status(
                    client,
                    lambda b: b["provider_status"]["challenge_detected_workers"] == 1,
                )
                paused_chal = await client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "gpt-4o",
                        "stream": False,
                        "messages": [{"role": "user", "content": "hi"}],
                    },
                )
                assert paused_chal.status_code == 503
                assert paused_chal.headers.get("retry-after") == "30"
                assert paused_chal.json()["error"]["code"] == "challenge_detected"

                # Recovery back to ready
                await ws.send(
                    json.dumps(
                        {
                            "type": "state_changed",
                            "page_state": "ready",
                            "detail": "",
                        }
                    )
                )
                await _poll_status(client, lambda b: b["ready"] is True)

        asyncio.run(_run())
