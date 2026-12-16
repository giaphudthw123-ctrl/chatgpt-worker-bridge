import json

import httpx
import pytest
from fastapi.testclient import TestClient

from cwb.api import create_app
from cwb.cli import parser as cli_parser
from cwb.config import Settings
from cwb.openai_api import estimate_tokens
from cwb.openai_provider import OpenAIUpstreamProvider
from cwb.provider import MockProvider, ProviderError


class FaultyProvider(MockProvider):
    async def stream(self, request):
        prompt = request.message.prompt
        if prompt == "fail-auth":
            raise ProviderError("auth_required", "Please log in manually.", retry_after=30)
        if prompt == "fail-challenge":
            raise ProviderError("challenge_detected", "Complete verification in tab.", retry_after=30)
        if prompt == "fail-upstream-auth":
            raise ProviderError("upstream_auth", "Invalid upstream key.")
        if prompt == "fail-timeout":
            raise ProviderError("timeout", "Upstream timed out.")
        if prompt == "fail-rate-limit":
            raise ProviderError("rate_limit", "Too many requests.", retry_after=5)
        if prompt == "fail-midstream":
            yield "partial "
            raise ProviderError("upstream_error", "Upstream disconnected.")
        if prompt == "cjk-reply":
            yield "你好世界"
            return
        async for item in super().stream(request):
            yield item


def _parse_sse(text: str) -> list[str]:
    events: list[str] = []
    for line in text.splitlines():
        if line.startswith("data: "):
            events.append(line.removeprefix("data: "))
    return events


def test_health_status_and_doctor_endpoints():
    with TestClient(create_app(MockProvider()), base_url="http://localhost") as client:
        health = client.get("/health")
        assert health.status_code == 200
        assert health.json()["status"] == "ok"
        assert health.json()["service"] == "chatgpt-worker-bridge"
        assert "X-Request-ID" in health.headers

        for path in ("/status", "/v1/status"):
            res = client.get(path)
            assert res.status_code == 200
            body = res.json()
            assert body["status"] == "ok"
            assert body["provider"] == "mock"
            assert body["ready"] is True
            assert body["active_jobs"] == 0
            assert body["max_concurrent"] == 4
            assert body["provider_status"]["ready"] is True

        doc = client.get("/doctor")
        assert doc.status_code == 200
        assert doc.json()["provider_status"]["provider"] == "mock"


def test_models_endpoints_and_404_envelope():
    with TestClient(create_app(MockProvider()), base_url="http://localhost") as client:
        listing = client.get("/v1/models")
        assert listing.status_code == 200
        body = listing.json()
        assert body["object"] == "list"
        ids = {item["id"] for item in body["data"]}
        assert {"default", "instant"}.issubset(ids)

        single = client.get("/v1/models/default")
        assert single.status_code == 200
        assert single.json()["id"] == "default"
        assert single.json()["object"] == "model"

        missing = client.get("/v1/models/no-such-model")
        assert missing.status_code == 404
        err = missing.json()["error"]
        assert err["type"] == "invalid_request_error"
        assert err["code"] == "model_not_found"


def test_chat_completions_non_stream_multimodal_and_ephemeral_cleanup():
    with TestClient(create_app(FaultyProvider()), base_url="http://localhost") as client:
        res = client.post(
            "/v1/chat/completions",
            json={
                "model": "default",
                "messages": [
                    {"role": "system", "content": "System hint"},
                    {
                        "role": "user",
                        "content": [
                            {"type": "text", "text": "Hello multimodal"},
                            {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}},
                        ],
                    },
                ],
                "temperature": 0.7,
                "top_p": 0.9,
                "max_tokens": 128,
                "seed": 42,
                "user": "tester",
            },
        )
        assert res.status_code == 200, res.text
        data = res.json()
        assert data["id"].startswith("chatcmpl-")
        assert data["object"] == "chat.completion"
        assert data["model"] == "default"
        assert data["choices"][0]["message"]["role"] == "assistant"
        assert "Hello multimodal" in data["choices"][0]["message"]["content"]
        assert "System hint" in data["choices"][0]["message"]["content"]
        assert data["choices"][0]["finish_reason"] == "stop"
        assert data["usage"]["prompt_tokens"] > 0
        assert data["usage"]["completion_tokens"] > 0
        assert data["usage"]["total_tokens"] == (
            data["usage"]["prompt_tokens"] + data["usage"]["completion_tokens"]
        )

        # Ephemeral session was cleaned up — no leaked sessions!
        assert client.get("/sessions").json() == []


def test_chat_completions_cjk_token_estimation():
    assert estimate_tokens("") == 0
    assert estimate_tokens("abcd") == 1
    assert estimate_tokens("你好世界") == 4
    assert estimate_tokens("hi你好") == 3  # 2 CJK + ceil(2/4)=1

    with TestClient(create_app(FaultyProvider()), base_url="http://localhost") as client:
        res = client.post(
            "/v1/chat/completions",
            json={"model": "default", "messages": [{"role": "user", "content": "cjk-reply"}]},
        )
        assert res.status_code == 200
        assert res.json()["usage"]["completion_tokens"] == 4


def test_chat_completions_streaming_with_include_usage_and_cleanup():
    with TestClient(create_app(MockProvider()), base_url="http://localhost") as client:
        res = client.post(
            "/v1/chat/completions",
            json={
                "model": "instant",
                "stream": True,
                "stream_options": {"include_usage": True},
                "messages": [{"role": "user", "content": "Stream me"}],
            },
        )
        assert res.status_code == 200
        assert "text/event-stream" in res.headers["content-type"]

        raw_events = _parse_sse(res.text)
        assert raw_events[-1] == "[DONE]"
        chunks = [json.loads(item) for item in raw_events[:-1]]
        assert chunks[0]["object"] == "chat.completion.chunk"
        assert chunks[0]["choices"][0]["delta"]["role"] == "assistant"
        assembled = "".join(
            c["choices"][0]["delta"].get("content", "")
            for c in chunks
            if c["choices"]
        )
        assert "Stream me" in assembled
        # Penultimate chunk before usage has finish_reason == stop
        assert chunks[-2]["choices"][0]["finish_reason"] == "stop"
        # Final chunk before [DONE] is usage chunk
        assert chunks[-1]["choices"] == []
        assert chunks[-1]["usage"]["total_tokens"] > 0

        # Ephemeral session cleaned up after stream ends
        assert client.get("/sessions").json() == []


def test_chat_completions_session_continuity_header():
    with TestClient(create_app(MockProvider()), base_url="http://localhost") as client:
        session_id = client.post("/sessions").json()["session_id"]
        first = client.post(
            "/v1/chat/completions",
            headers={"X-CWB-Session-Id": session_id},
            json={"model": "default", "messages": [{"role": "user", "content": "Turn one"}]},
        )
        assert first.status_code == 200

        second = client.post(
            "/v1/chat/completions",
            headers={"X-CWB-Session-Id": session_id},
            json={"model": "default", "messages": [{"role": "user", "content": "Turn two"}]},
        )
        assert second.status_code == 200
        assert 'Previous prompts: ["Turn one"]' in second.json()["choices"][0]["message"]["content"]

        # Persistent session is preserved (not deleted)
        sessions = client.get("/sessions").json()
        assert len(sessions) == 1
        assert sessions[0]["session_id"] == session_id
        assert sessions[0]["turns"] == 2

        missing = client.post(
            "/v1/chat/completions",
            headers={"X-CWB-Session-Id": "does-not-exist"},
            json={"model": "default", "messages": [{"role": "user", "content": "Hi"}]},
        )
        assert missing.status_code == 404
        assert missing.json()["error"]["code"] == "session_not_found"


@pytest.mark.parametrize(
    ("payload", "expected_status"),
    [
        ({"model": "default", "messages": [], "stream": True}, 400),
        ({"model": "default", "messages": [{"role": "user", "content": "   "}], "stream": True}, 400),
        ({"model": "default", "messages": [{"role": "user", "content": "hi"}], "temperature": 3.0, "stream": True}, 400),
        ({"model": "default", "messages": [{"role": "user", "content": "hi"}], "top_p": 1.5, "stream": True}, 400),
        ({"model": "default", "messages": [{"role": "user", "content": "hi"}], "max_tokens": 0, "stream": True}, 400),
        ({"model": "unknown-model", "messages": [{"role": "user", "content": "hi"}], "stream": True}, 404),
    ],
)
def test_pre_stream_validation_returns_json_error(payload, expected_status):
    with TestClient(create_app(MockProvider()), base_url="http://localhost") as client:
        res = client.post("/v1/chat/completions", json=payload)
        assert res.status_code == expected_status
        assert "application/json" in res.headers["content-type"]
        assert "error" in res.json()
        assert res.json()["error"]["type"] == "invalid_request_error"


def test_mid_stream_error_emits_error_chunk_and_done():
    with TestClient(create_app(FaultyProvider()), base_url="http://localhost") as client:
        res = client.post(
            "/v1/chat/completions",
            json={
                "model": "default",
                "stream": True,
                "messages": [{"role": "user", "content": "fail-midstream"}],
            },
        )
        assert res.status_code == 200
        raw_events = _parse_sse(res.text)
        assert raw_events[-1] == "[DONE]"
        chunks = [json.loads(item) for item in raw_events[:-1]]
        joined = "".join(c["choices"][0]["delta"].get("content", "") for c in chunks)
        assert "partial " in joined
        assert "[ERROR] Upstream disconnected." in joined
        assert chunks[-1]["choices"][0]["finish_reason"] == "stop"


@pytest.mark.parametrize(
    ("prompt", "expected_status", "expected_code", "has_retry_after"),
    [
        ("fail-auth", 503, "auth_required", True),
        ("fail-challenge", 503, "challenge_detected", True),
        ("fail-upstream-auth", 502, "upstream_auth_error", False),
        ("fail-timeout", 504, "upstream_timeout", False),
        ("fail-rate-limit", 429, "rate_limit_exceeded", True),
    ],
)
def test_provider_error_http_mapping(prompt, expected_status, expected_code, has_retry_after):
    with TestClient(create_app(FaultyProvider()), base_url="http://localhost") as client:
        res = client.post(
            "/v1/chat/completions",
            json={"model": "default", "messages": [{"role": "user", "content": prompt}]},
        )
        assert res.status_code == expected_status
        err = res.json()["error"]
        assert err["code"] == expected_code
        if has_retry_after:
            assert "Retry-After" in res.headers


def test_bearer_auth_and_public_health():
    settings = Settings(_env_file=None, api_key="secret-token-123")
    with TestClient(create_app(MockProvider(), settings=settings), base_url="http://localhost") as client:
        assert client.get("/health").status_code == 200

        unauth = client.get("/v1/models")
        assert unauth.status_code == 401
        assert unauth.json()["error"]["code"] == "invalid_api_key"

        wrong = client.get("/v1/models", headers={"Authorization": "Bearer wrong"})
        assert wrong.status_code == 401

        ok = client.get("/v1/models", headers={"Authorization": "Bearer secret-token-123"})
        assert ok.status_code == 200


def test_rate_limiter_middleware_and_health_bypass():
    settings = Settings(
        _env_file=None,
        rate_limit_enabled=True,
        rate_limit_window_ms=60_000,
        rate_limit_max_requests=2,
    )
    with TestClient(create_app(MockProvider(), settings=settings), base_url="http://localhost") as client:
        r1 = client.get("/v1/models")
        assert r1.status_code == 200
        assert r1.headers["X-RateLimit-Limit"] == "2"
        assert r1.headers["X-RateLimit-Remaining"] == "1"

        r2 = client.get("/v1/models")
        assert r2.status_code == 200
        assert r2.headers["X-RateLimit-Remaining"] == "0"

        r3 = client.get("/v1/models")
        assert r3.status_code == 429
        assert r3.json()["error"]["code"] == "rate_limit_exceeded"
        assert "Retry-After" in r3.headers

        # /health always bypasses rate limiter
        assert client.get("/health").status_code == 200


def test_cors_and_request_id_propagation():
    settings = Settings(_env_file=None, cors_origins=["https://example.org"])
    with TestClient(create_app(MockProvider(), settings=settings), base_url="http://localhost") as client:
        res = client.get(
            "/v1/models",
            headers={"Origin": "https://example.org", "X-Request-ID": "trace-42"},
        )
        assert res.status_code == 200
        assert res.headers["access-control-allow-origin"] == "https://example.org"
        assert res.headers["X-Request-ID"] == "trace-42"


def test_v1_validation_and_unknown_route_use_openai_error_envelope():
    with TestClient(create_app(MockProvider()), base_url="http://localhost") as client:
        bad = client.post("/v1/chat/completions", json={"model": "default"})
        assert bad.status_code == 400
        assert bad.json()["error"]["type"] == "invalid_request_error"
        assert bad.json()["error"]["code"] == "invalid_request"

        not_found = client.get("/v1/does-not-exist")
        assert not_found.status_code == 404
        assert not_found.json()["error"]["type"] == "invalid_request_error"
        assert not_found.json()["error"]["code"] == "not_found"


def test_cli_serve_parser_supports_openai_host_and_env_file(tmp_path):
    env_file = tmp_path / "custom.env"
    args = cli_parser().parse_args(
        ["serve", "--provider", "openai", "--host", "0.0.0.0", "--port", "9000", "--env-file", str(env_file)]
    )
    assert args.provider == "openai"
    assert args.host == "0.0.0.0"
    assert args.port == 9000
    assert args.env_file == env_file


def test_full_stack_openai_api_with_openai_upstream_provider():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/models"):
            return httpx.Response(200, json={"object": "list", "data": [{"id": "upstream-gpt"}]})
        sse = (
            'data: {"choices":[{"delta":{"content":"Via "}}]}\n\n'
            'data: {"choices":[{"delta":{"content":"upstream"}}]}\n\n'
            "data: [DONE]\n\n"
        )
        return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, text=sse)

    upstream_client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = OpenAIUpstreamProvider(
        base_url="http://upstream.local/v1",
        api_key="sk-upstream",
        default_model="upstream-gpt",
        client=upstream_client,
    )
    with TestClient(create_app(provider), base_url="http://localhost") as client:
        models = client.get("/v1/models").json()
        assert [m["id"] for m in models["data"]] == ["upstream-gpt"]

        res = client.post(
            "/v1/chat/completions",
            json={
                "model": "upstream-gpt",
                "messages": [{"role": "user", "content": "ping"}],
            },
        )
        assert res.status_code == 200
        assert res.json()["choices"][0]["message"]["content"] == "Via upstream"


def test_models_created_uses_unix_epoch_timestamp():
    with TestClient(create_app(MockProvider()), base_url="http://localhost") as client:
        listing = client.get("/v1/models")
        assert listing.status_code == 200
        for item in listing.json()["data"]:
            assert isinstance(item["created"], int)
            assert item["created"] > 1_700_000_000

        single = client.get("/v1/models/default")
        assert single.status_code == 200
        assert isinstance(single.json()["created"], int)
        assert single.json()["created"] > 1_700_000_000


def test_ephemeral_chat_completions_no_jobs_or_sessions_leak(monkeypatch):
    import asyncio
    from cwb import bridge as bridge_mod

    captured_bridges: list[bridge_mod.Bridge] = []
    orig_init = bridge_mod.Bridge.__init__

    def spy_init(self, *args, **kwargs):
        orig_init(self, *args, **kwargs)
        captured_bridges.append(self)

    monkeypatch.setattr(bridge_mod.Bridge, "__init__", spy_init)

    class SlowCancelProvider(MockProvider):
        async def stream(self, request):
            if request.message.prompt == "slow-cancel":
                yield "first "
                await asyncio.sleep(5.0)
                yield "never"
                return
            async for item in super().stream(request):
                yield item

    app = create_app(SlowCancelProvider(), max_concurrent=2)
    bridge = captured_bridges[-1]

    with TestClient(app, base_url="http://localhost") as client:
        # Sequential non-stream and stream requests
        for i in range(6):
            res = client.post(
                "/v1/chat/completions",
                json={
                    "model": "instant" if i % 2 == 0 else "default",
                    "stream": bool(i % 2),
                    "messages": [{"role": "user", "content": f"hello {i}"}],
                },
            )
            assert res.status_code == 200
            assert len(bridge.sessions) == 0
            assert len(bridge.jobs) == 0
            assert len(bridge.running) == 0

    # Cancelled streaming request (client disconnects mid-stream)
    async def run_cancelled_stream():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://localhost") as aclient:
            async with aclient.stream(
                "POST",
                "/v1/chat/completions",
                json={
                    "model": "default",
                    "stream": True,
                    "messages": [{"role": "user", "content": "slow-cancel"}],
                },
            ) as resp:
                assert resp.status_code == 200
                async for line in resp.aiter_lines():
                    if line.startswith("data: "):
                        break
        await asyncio.sleep(0.05)

    asyncio.run(run_cancelled_stream())
    assert len(bridge.sessions) == 0
    assert len(bridge.jobs) == 0
    assert len(bridge.running) == 0


def test_bearer_auth_runs_before_body_validation_and_strips_whitespace_key():
    settings = Settings(_env_file=None, api_key="  secret-key  ")
    assert settings.api_key == "secret-key"
    with TestClient(create_app(MockProvider(), settings=settings), base_url="http://localhost") as client:
        # Unauthenticated invalid body {} must return 401, not 400
        res = client.post("/v1/chat/completions", json={})
        assert res.status_code == 401
        assert res.json()["error"]["type"] == "authentication_error"
        assert res.json()["error"]["code"] == "invalid_api_key"

        # Authenticated invalid body {} returns 400
        authed_bad = client.post(
            "/v1/chat/completions",
            headers={"Authorization": "Bearer secret-key"},
            json={},
        )
        assert authed_bad.status_code == 400
        assert authed_bad.json()["error"]["type"] == "invalid_request_error"

    # Whitespace-only api_key must NOT lock out requests
    ws_settings = Settings(_env_file=None, api_key="   \t  ")
    assert ws_settings.api_key == ""
    with TestClient(create_app(MockProvider(), settings=ws_settings), base_url="http://localhost") as client:
        assert client.get("/v1/models").status_code == 200


def test_sliding_window_rate_limiter_bounds_buckets_under_high_cardinality():
    from cwb.ratelimit import SlidingWindowRateLimiter

    limiter = SlidingWindowRateLimiter(window_ms=60_000, max_requests=5, max_buckets=500)
    for i in range(2_600):
        res = limiter.check(f"10.0.{i // 256}.{i % 256}", now=1000.0)
        assert res.allowed is True
    assert len(limiter._buckets) <= 500


def test_x_request_id_sanitization():
    with TestClient(create_app(MockProvider()), base_url="http://localhost") as client:
        ok = client.get("/health", headers={"X-Request-ID": "valid-req_123.abc"})
        assert ok.headers["X-Request-ID"] == "valid-req_123.abc"

        too_long = "a" * 200
        r_long = client.get("/health", headers={"X-Request-ID": too_long})
        assert r_long.headers["X-Request-ID"] != too_long
        assert len(r_long.headers["X-Request-ID"]) == 32

        r_ctrl = client.get("/health", headers={"X-Request-ID": "bad\x07id"})
        assert r_ctrl.headers["X-Request-ID"] != "bad\x07id"
        assert len(r_ctrl.headers["X-Request-ID"]) == 32

        r_space = client.get("/health", headers={"X-Request-ID": "   "})
        assert len(r_space.headers["X-Request-ID"]) == 32


