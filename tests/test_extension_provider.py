import asyncio
import json
import threading
import time

import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from cwb.api import create_app
from cwb.cli import parser
from cwb.config import Settings
from cwb.extension_provider import ExtensionWebSocketProvider
from cwb.provider import Message, MockProvider, Request

BASE_URL = "http://127.0.0.1:8765"
WS_URL = "ws://127.0.0.1:8765/ws/extension"


def _make_app(provider: ExtensionWebSocketProvider, max_concurrent: int = 4):
    return create_app(
        provider=provider,
        max_concurrent=max_concurrent,
        settings=Settings(_env_file=None),
    )


def test_ws_extension_returns_4404_when_other_provider_active():
    app = create_app(provider=MockProvider(), settings=Settings(_env_file=None))
    with TestClient(app, base_url=BASE_URL) as client:
        with client.websocket_connect(WS_URL) as ws:
            with pytest.raises(WebSocketDisconnect) as exc_info:
                ws.receive_text()
            assert exc_info.value.code == 4404


def test_ws_extension_token_auth_rejects_missing_and_wrong_tokens():
    provider = ExtensionWebSocketProvider(token="super-secret-token")
    app = _make_app(provider)
    with TestClient(app, base_url=BASE_URL) as client:
        # Missing token
        with client.websocket_connect(WS_URL) as ws:
            with pytest.raises(WebSocketDisconnect) as exc_info:
                ws.receive_text()
            assert exc_info.value.code == 4401

        # Wrong query token
        with client.websocket_connect(f"{WS_URL}?token=wrong") as ws:
            with pytest.raises(WebSocketDisconnect) as exc_info:
                ws.receive_text()
            assert exc_info.value.code == 4401

        # Wrong Bearer header
        with client.websocket_connect(
            WS_URL, headers={"Authorization": "Bearer wrong"}
        ) as ws:
            with pytest.raises(WebSocketDisconnect) as exc_info:
                ws.receive_text()
            assert exc_info.value.code == 4401


def test_ws_extension_token_auth_accepts_bearer_and_query_param_and_welcome():
    provider = ExtensionWebSocketProvider(token="my-token-123", heartbeat_interval_s=15.0)
    app = _make_app(provider)
    with TestClient(app, base_url=BASE_URL) as client:
        # Bearer header
        with client.websocket_connect(
            WS_URL, headers={"Authorization": "Bearer my-token-123"}
        ) as ws:
            ws.send_json({
                "type": "hello",
                "worker_id": "worker-bearer",
                "extension_version": "0.2.0",
                "tab_url": "https://chatgpt.com/",
                "models": ["default", "gpt-4o"],
                "page_state": "ready",
            })
            welcome = ws.receive_json()
            assert welcome == {
                "type": "welcome",
                "worker_id": "worker-bearer",
                "heartbeat_interval_s": 15.0,
            }

        # Query parameter
        with client.websocket_connect(f"{WS_URL}?token=my-token-123") as ws:
            ws.send_json({
                "type": "hello",
                "worker_id": "worker-query",
                "extension_version": "0.2.0",
                "tab_url": "https://chatgpt.com/",
                "models": ["default", "o3-mini"],
                "page_state": "ready",
            })
            welcome = ws.receive_json()
            assert welcome["type"] == "welcome"
            assert welcome["worker_id"] == "worker-query"


def test_status_and_doctor_report_worker_counts():
    provider = ExtensionWebSocketProvider(token="tok")
    app = _make_app(provider)
    with TestClient(app, base_url=BASE_URL) as client:
        st0 = client.get("/v1/status").json()
        assert st0["ready"] is False
        assert st0["status"] == "degraded"
        assert st0["provider_status"]["connected_workers"] == 0
        assert st0["provider_status"]["ready_workers"] == 0

        with client.websocket_connect(f"{WS_URL}?token=tok") as ws:
            ws.send_json({
                "type": "hello",
                "worker_id": "w1",
                "extension_version": "0.2.0",
                "tab_url": "https://chatgpt.com/",
                "models": ["default", "gpt-4o"],
                "page_state": "ready",
            })
            assert ws.receive_json()["type"] == "welcome"

            st1 = client.get("/v1/status").json()
            assert st1["ready"] is True
            assert st1["status"] == "ok"
            assert st1["provider_status"]["connected_workers"] == 1
            assert st1["provider_status"]["ready_workers"] == 1

            doc = client.get("/doctor").json()
            assert doc["provider"] == "extension"
            assert doc["supports_files"] is False
            assert doc["provider_status"]["connected_workers"] == 1
            assert doc["provider_status"]["ready_workers"] == 1

            # Transition to auth_required
            ws.send_json({"type": "state_changed", "page_state": "auth_required", "detail": "Sign in"})
            # Give server a tiny moment to process state_changed
            time.sleep(0.05)
            st2 = client.get("/v1/status").json()
            assert st2["ready"] is False
            assert st2["provider_status"]["auth_required_workers"] == 1


def test_no_worker_connected_returns_503_with_retry_after():
    provider = ExtensionWebSocketProvider()
    app = _make_app(provider)
    with TestClient(app, base_url=BASE_URL) as client:
        resp = client.post(
            "/v1/chat/completions",
            json={"model": "default", "messages": [{"role": "user", "content": "Hello"}]},
        )
        assert resp.status_code == 503
        assert resp.headers.get("retry-after") == "5"
        body = resp.json()
        assert body["error"]["type"] == "service_unavailable"
        assert body["error"]["code"] == "worker_unavailable"


def test_non_streaming_and_streaming_chat_completions():
    provider = ExtensionWebSocketProvider(token="tok")
    app = _make_app(provider)
    with TestClient(app, base_url=BASE_URL) as client:
        with client.websocket_connect(f"{WS_URL}?token=tok") as ws:
            ws.send_json({
                "type": "hello",
                "worker_id": "w-stream",
                "extension_version": "0.2.0",
                "tab_url": "https://chatgpt.com/",
                "models": ["default", "gpt-4o"],
                "page_state": "ready",
            })
            assert ws.receive_json()["type"] == "welcome"

            # 1) Non-streaming: test delta + completed with extra tail (no duplication!)
            result_holder: dict = {}

            def call_non_stream():
                result_holder["resp"] = client.post(
                    "/v1/chat/completions",
                    json={"model": "gpt-4o", "messages": [{"role": "user", "content": "Say hi"}]},
                )

            t = threading.Thread(target=call_non_stream)
            t.start()

            job_msg = ws.receive_json()
            assert job_msg["type"] == "run_job"
            assert job_msg["model"] == "gpt-4o"
            assert job_msg["prompt"] == "Say hi"
            req_id = job_msg["request_id"]

            ws.send_json({"type": "job_started", "request_id": req_id})
            ws.send_json({"type": "delta", "request_id": req_id, "text": "Hello "})
            ws.send_json({"type": "delta", "request_id": req_id, "text": "world"})
            # completed.text extends beyond streamed deltas by "!" -> should yield only "!"
            ws.send_json({"type": "completed", "request_id": req_id, "text": "Hello world!"})

            t.join(timeout=5)
            resp = result_holder["resp"]
            assert resp.status_code == 200
            data = resp.json()
            assert data["choices"][0]["message"]["content"] == "Hello world!"

            # 2) Streaming SSE
            stream_holder: dict = {}

            def call_stream():
                stream_holder["resp"] = client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "gpt-4o",
                        "stream": True,
                        "messages": [{"role": "user", "content": "Stream please"}],
                    },
                )

            t2 = threading.Thread(target=call_stream)
            t2.start()

            job_msg2 = ws.receive_json()
            assert job_msg2["type"] == "run_job"
            req_id2 = job_msg2["request_id"]
            ws.send_json({"type": "delta", "request_id": req_id2, "text": "Part 1 "})
            ws.send_json({"type": "delta", "request_id": req_id2, "text": "Part 2"})
            # completed.text equals already streamed text -> must not duplicate!
            ws.send_json({"type": "completed", "request_id": req_id2, "text": "Part 1 Part 2"})

            t2.join(timeout=5)
            resp2 = stream_holder["resp"]
            assert resp2.status_code == 200
            assert "text/event-stream" in resp2.headers["content-type"]

            chunks = []
            saw_done = False
            for line in resp2.text.splitlines():
                if not line.startswith("data: "):
                    continue
                payload = line[6:].strip()
                if payload == "[DONE]":
                    saw_done = True
                    break
                obj = json.loads(payload)
                content = obj["choices"][0]["delta"].get("content")
                if content:
                    chunks.append(content)
            assert saw_done is True
            assert "".join(chunks) == "Part 1 Part 2"


def test_auth_required_and_challenge_detected_return_503_with_retry_after():
    provider = ExtensionWebSocketProvider()
    app = _make_app(provider)
    with TestClient(app, base_url=BASE_URL) as client:
        with client.websocket_connect(WS_URL) as ws:
            ws.send_json({
                "type": "hello",
                "worker_id": "w-auth",
                "page_state": "auth_required",
            })
            assert ws.receive_json()["type"] == "welcome"

            r1 = client.post(
                "/v1/chat/completions",
                json={"model": "default", "messages": [{"role": "user", "content": "Hi"}]},
            )
            assert r1.status_code == 503
            assert r1.headers.get("retry-after") == "30"
            assert r1.json()["error"]["code"] == "auth_required"

            ws.send_json({
                "type": "state_changed",
                "page_state": "challenge_detected",
                "detail": "Turnstile visible",
            })
            time.sleep(0.05)

            r2 = client.post(
                "/v1/chat/completions",
                json={"model": "default", "messages": [{"role": "user", "content": "Hi"}]},
            )
            assert r2.status_code == 503
            assert r2.headers.get("retry-after") == "30"
            assert r2.json()["error"]["code"] == "challenge_detected"


def test_worker_disconnect_mid_job_returns_502():
    provider = ExtensionWebSocketProvider()
    app = _make_app(provider)
    with TestClient(app, base_url=BASE_URL) as client:
        result_holder: dict = {}

        with client.websocket_connect(WS_URL) as ws:
            ws.send_json({"type": "hello", "worker_id": "w-drop", "page_state": "ready"})
            assert ws.receive_json()["type"] == "welcome"

            def run_req():
                result_holder["resp"] = client.post(
                    "/v1/chat/completions",
                    json={"model": "default", "messages": [{"role": "user", "content": "Drop me"}]},
                )

            t = threading.Thread(target=run_req)
            t.start()

            job_msg = ws.receive_json()
            assert job_msg["type"] == "run_job"
            ws.send_json({"type": "delta", "request_id": job_msg["request_id"], "text": "partial"})
            # Disconnect mid-job by exiting context manager

        t.join(timeout=5)
        resp = result_holder["resp"]
        assert resp.status_code == 502
        assert resp.json()["error"]["code"] == "upstream_error"


def test_cancel_request_forwards_cancel_job_to_worker():
    provider = ExtensionWebSocketProvider()
    app = _make_app(provider)
    with TestClient(app, base_url=BASE_URL) as client:
        with client.websocket_connect(WS_URL) as ws:
            ws.send_json({"type": "hello", "worker_id": "w-cancel", "page_state": "ready"})
            assert ws.receive_json()["type"] == "welcome"

            session_id = client.post("/sessions").json()["session_id"]
            send_resp = client.post(
                f"/sessions/{session_id}/send",
                json={"prompt": "Long running task", "model": "default"},
            )
            assert send_resp.status_code == 202
            req_id = send_resp.json()["request_id"]

            job_msg = ws.receive_json()
            assert job_msg["type"] == "run_job"
            assert job_msg["request_id"] == req_id

            cancel_resp = client.post(f"/requests/{req_id}/cancel")
            assert cancel_resp.status_code == 200
            assert cancel_resp.json()["status"] == "cancelled"

            cancel_msg = ws.receive_json()
            assert cancel_msg == {"type": "cancel_job", "request_id": req_id}


def test_heartbeat_timeout_closes_stale_worker():
    provider = ExtensionWebSocketProvider(
        heartbeat_interval_s=0.1,
        heartbeat_timeout_s=0.15,
    )
    app = _make_app(provider)
    with TestClient(app, base_url=BASE_URL) as client:
        with client.websocket_connect(WS_URL) as ws:
            ws.send_json({"type": "hello", "worker_id": "w-stale", "page_state": "ready"})
            assert ws.receive_json()["type"] == "welcome"

            ping_msg = ws.receive_json()
            assert ping_msg["type"] == "ping"
            assert "ts" in ping_msg

            # Intentionally do NOT send pong -> server should close with 1001
            with pytest.raises(WebSocketDisconnect) as exc_info:
                ws.receive_text()
            assert exc_info.value.code == 1001

        assert provider.status()["connected_workers"] == 0


def test_queue_timeout_returns_503_when_worker_busy():
    provider = ExtensionWebSocketProvider(queue_timeout_s=0.2)
    app = _make_app(provider, max_concurrent=4)
    with TestClient(app, base_url=BASE_URL) as client:
        with client.websocket_connect(WS_URL) as ws:
            ws.send_json({"type": "hello", "worker_id": "w-busy", "page_state": "ready"})
            assert ws.receive_json()["type"] == "welcome"

            # Occupy the only worker with a native session job
            session_id = client.post("/sessions").json()["session_id"]
            job1 = client.post(
                f"/sessions/{session_id}/send",
                json={"prompt": "First job", "model": "default"},
            ).json()
            run_msg = ws.receive_json()
            assert run_msg["type"] == "run_job"

            # Second request waits 0.2s and fails with 503 worker_unavailable
            r2 = client.post(
                "/v1/chat/completions",
                json={"model": "default", "messages": [{"role": "user", "content": "Second job"}]},
            )
            assert r2.status_code == 503
            assert r2.headers.get("retry-after") == "5"
            assert r2.json()["error"]["code"] == "worker_unavailable"

            # Finish first job cleanly
            ws.send_json({"type": "completed", "request_id": job1["request_id"], "text": "Done"})


def test_local_client_only_preserved_with_extension_provider():
    provider = ExtensionWebSocketProvider()
    app = _make_app(provider)
    with TestClient(app, base_url=BASE_URL) as client:
        resp = client.get("/doctor", headers={"Origin": "https://example.org"})
        assert resp.status_code == 403


def test_cli_accepts_extension_provider():
    args = parser().parse_args(["serve", "--provider", "extension", "--port", "9001"])
    assert args.command == "serve"
    assert args.provider == "extension"
    assert args.port == 9001


def test_cross_worker_job_spoofing_is_ignored():
    provider = ExtensionWebSocketProvider()
    app = _make_app(provider)
    with TestClient(app, base_url=BASE_URL) as client:
        with client.websocket_connect(WS_URL) as ws_a, client.websocket_connect(WS_URL) as ws_b:
            ws_a.send_json({"type": "hello", "worker_id": "w-a", "page_state": "ready"})
            assert ws_a.receive_json()["type"] == "welcome"
            ws_b.send_json({"type": "hello", "worker_id": "w-b", "page_state": "ready"})
            assert ws_b.receive_json()["type"] == "welcome"

            result_holder: dict = {}

            def call_req():
                result_holder["resp"] = client.post(
                    "/v1/chat/completions",
                    json={"model": "default", "messages": [{"role": "user", "content": "Real prompt"}]},
                )

            t = threading.Thread(target=call_req)
            t.start()

            job_msg = ws_a.receive_json()
            assert job_msg["type"] == "run_job"
            req_id = job_msg["request_id"]

            # Worker B attempts to spoof delta, error, and completed for Worker A's active request
            ws_b.send_json({"type": "delta", "request_id": req_id, "text": "HIJACKED_BY_B"})
            ws_b.send_json({"type": "error", "request_id": req_id, "code": "auth_required", "message": "spoofed"})
            ws_b.send_json({"type": "completed", "request_id": req_id, "text": "HIJACKED_BY_B"})
            time.sleep(0.05)

            # Worker A sends the legitimate response
            ws_a.send_json({"type": "delta", "request_id": req_id, "text": "REAL_FROM_A"})
            ws_a.send_json({"type": "completed", "request_id": req_id, "text": "REAL_FROM_A"})

            t.join(timeout=5)
            resp = result_holder["resp"]
            assert resp.status_code == 200
            assert resp.json()["choices"][0]["message"]["content"] == "REAL_FROM_A"


def test_ws_extension_origin_validation_blocks_arbitrary_and_allows_local_and_extension():
    provider = ExtensionWebSocketProvider()
    app = _make_app(provider)
    with TestClient(app, base_url=BASE_URL) as client:
        for bad_origin in (
            "https://evil.example.com",
            "http://localhost.evil.com",
            "null",
            "ftp://localhost",
        ):
            with client.websocket_connect(WS_URL, headers={"Origin": bad_origin}) as ws:
                with pytest.raises(WebSocketDisconnect) as exc_info:
                    ws.receive_text()
                assert exc_info.value.code == 4403

        for good_origin in (
            None,
            "chrome-extension://abcdefghijklmnop",
            "moz-extension://12345678-1234-1234-1234-1234567890ab",
            "http://localhost:3000",
            "https://localhost",
            "http://127.0.0.1:8765",
            "http://[::1]:8765",
        ):
            headers = {"Origin": good_origin} if good_origin is not None else {}
            with client.websocket_connect(WS_URL, headers=headers) as ws:
                ws.send_json({"type": "hello", "worker_id": "w-origin", "page_state": "ready"})
                welcome = ws.receive_json()
                assert welcome["type"] == "welcome"


def test_pre_hello_worker_is_not_dispatched_and_hello_auth_required_fails_fast():
    provider = ExtensionWebSocketProvider(queue_timeout_s=2.0)
    app = _make_app(provider)
    with TestClient(app, base_url=BASE_URL) as client:
        with client.websocket_connect(WS_URL) as ws:
            # Before hello, worker is connected but NOT ready
            st = client.get("/v1/status").json()
            assert st["provider_status"]["connected_workers"] == 1
            assert st["provider_status"]["ready_workers"] == 0
            assert st["ready"] is False

            result_holder: dict = {}

            def call_req():
                result_holder["resp"] = client.post(
                    "/v1/chat/completions",
                    json={"model": "default", "messages": [{"role": "user", "content": "Early req"}]},
                )

            t = threading.Thread(target=call_req)
            t.start()
            time.sleep(0.05)

            # Must NOT have dispatched run_job before hello
            workers = list(provider.hub.workers.values())
            assert len(workers) == 1
            assert workers[0].active_request_id is None

            # Now send hello with auth_required -> queued request must fail fast with 503 auth_required
            ws.send_json({"type": "hello", "worker_id": "w-early-auth", "page_state": "auth_required"})
            assert ws.receive_json()["type"] == "welcome"

            t.join(timeout=3)
            resp = result_holder["resp"]
            assert resp.status_code == 503
            assert resp.json()["error"]["code"] == "auth_required"


def test_stream_job_releases_worker_on_cancellation_during_cancel_send():
    from cwb.extension_provider import ExtensionHub, ExtensionWorker

    class _CancelOnCancelJobWS:
        def __init__(self) -> None:
            self.sent: list[dict] = []

        async def send_text(self, text: str) -> None:
            payload = json.loads(text)
            self.sent.append(payload)
            if payload.get("type") == "cancel_job":
                raise asyncio.CancelledError()

    async def _run() -> None:
        hub = ExtensionHub(queue_timeout_s=1.0)
        ws = _CancelOnCancelJobWS()
        worker = ExtensionWorker(
            worker_id="w-cancel-safe",
            websocket=ws,  # type: ignore[arg-type]
            page_state="ready",
            welcomed=True,
        )
        hub.workers[worker.worker_id] = worker

        req = Request(
            request_id="req-cancel-safe",
            session_id="sess-1",
            model="default",
            message=Message(prompt="Hello", context="", files=()),
            history=(),
        )

        async def _consume() -> None:
            async for _ in hub.stream_job(req):
                pass

        task = asyncio.create_task(_consume())
        await asyncio.sleep(0.05)
        assert worker.active_request_id == "req-cancel-safe"

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        # Worker MUST be released even though cancel_job send raised CancelledError
        assert worker.active_request_id is None
        assert "req-cancel-safe" not in hub._job_queues

    asyncio.run(_run())


def test_malformed_retry_after_and_binary_ws_frames_do_not_crash_worker():
    provider = ExtensionWebSocketProvider()
    app = _make_app(provider)
    with TestClient(app, base_url=BASE_URL) as client:
        with client.websocket_connect(WS_URL) as ws:
            ws.send_json({"type": "hello", "worker_id": "w-robust", "page_state": "ready"})
            assert ws.receive_json()["type"] == "welcome"

            # Binary frame must be ignored without disconnecting worker
            ws.send_bytes(b"\x00\x01\x02binary")
            time.sleep(0.05)
            assert provider.status()["connected_workers"] == 1

            # 1) retry_after: Infinity must NOT crash with OverflowError
            holder1: dict = {}

            def call1():
                holder1["resp"] = client.post(
                    "/v1/chat/completions",
                    json={"model": "default", "messages": [{"role": "user", "content": "Inf test"}]},
                )

            t1 = threading.Thread(target=call1)
            t1.start()
            job1 = ws.receive_json()
            assert job1["type"] == "run_job"
            ws.send_text(
                '{"type":"error","request_id":"'
                + job1["request_id"]
                + '","code":"rate_limit","message":"slow down","retry_after":Infinity}'
            )
            t1.join(timeout=5)
            r1 = holder1["resp"]
            assert r1.status_code == 429
            assert r1.headers.get("retry-after") is None
            assert provider.status()["connected_workers"] == 1

            # 2) retry_after: true (bool) must NOT coerce to 1
            holder2: dict = {}

            def call2():
                holder2["resp"] = client.post(
                    "/v1/chat/completions",
                    json={"model": "default", "messages": [{"role": "user", "content": "Bool test"}]},
                )

            t2 = threading.Thread(target=call2)
            t2.start()
            job2 = ws.receive_json()
            assert job2["type"] == "run_job"
            ws.send_json({
                "type": "error",
                "request_id": job2["request_id"],
                "code": "rate_limit",
                "message": "bool retry",
                "retry_after": True,
            })
            t2.join(timeout=5)
            r2 = holder2["resp"]
            assert r2.status_code == 429
            assert r2.headers.get("retry-after") is None
            assert provider.status()["connected_workers"] == 1

            # 3) Worker remains healthy and completes a subsequent job
            holder3: dict = {}

            def call3():
                holder3["resp"] = client.post(
                    "/v1/chat/completions",
                    json={"model": "default", "messages": [{"role": "user", "content": "Still alive"}]},
                )

            t3 = threading.Thread(target=call3)
            t3.start()
            job3 = ws.receive_json()
            assert job3["type"] == "run_job"
            ws.send_json({"type": "completed", "request_id": job3["request_id"], "text": "Alive!"})
            t3.join(timeout=5)
            r3 = holder3["resp"]
            assert r3.status_code == 200
            assert r3.json()["choices"][0]["message"]["content"] == "Alive!"

