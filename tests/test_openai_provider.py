import asyncio
import json
import logging

import httpx
import pytest
from pydantic import ValidationError

from cwb.bridge import Bridge
from cwb.config import Settings, load_settings
from cwb.logging_config import JsonLogFormatter, TextLogFormatter, request_id_var
from cwb.openai_provider import OpenAIUpstreamProvider
from cwb.provider import Message, ProviderError, Request, Turn


def _make_request(
    prompt: str = "Hello",
    context: str = "",
    model: str = "default",
    history: tuple[Turn, ...] = (),
) -> Request:
    return Request(
        session_id="sess-1",
        request_id="req-1",
        model=model,
        history=history,
        message=Message(prompt=prompt, context=context, files=()),
    )


def test_settings_precedence_aliases_and_clamping(tmp_path, monkeypatch):
    env_file = tmp_path / ".env"
    env_file.write_text(
        "\n".join(
            [
                "HOST=0.0.0.0",
                "PORT=9001",
                "PROVIDER=openai",
                "API_KEY=from-dotenv",
                "UPSTREAM_BASE_URL=http://localhost:11434/v1",
                "UPSTREAM_MODEL_MAP=default=llama3,fast=phi3",
                "ALLOWED_HOSTS=localhost,127.0.0.1,0.0.0.0",
                "CORS_ORIGINS=https://a.example,https://b.example",
                "MAX_CONCURRENT=-5",
                "RATE_LIMIT_WINDOW_MS=0",
                "RATE_LIMIT_MAX_REQUESTS=0",
                "MAX_RETRIES=0",
                "APP_ENV=production",
            ]
        ),
        encoding="utf-8",
    )
    # OS env overrides .env
    monkeypatch.setenv("API_KEY", "from-os-env")
    monkeypatch.delenv("CWB_API_KEY", raising=False)

    settings = load_settings(env_file)
    assert settings.host == "0.0.0.0"
    assert settings.port == 9001
    assert settings.provider == "openai"
    assert settings.api_key == "from-os-env"
    assert settings.upstream_base_url == "http://localhost:11434/v1"
    assert settings.upstream_model_map == {"default": "llama3", "fast": "phi3"}
    assert settings.allowed_hosts == ["localhost", "127.0.0.1", "0.0.0.0"]
    assert settings.cors_origins == ["https://a.example", "https://b.example"]
    assert settings.max_concurrent == 1
    assert settings.rate_limit_window_ms == 100
    assert settings.rate_limit_max_requests == 1
    assert settings.upstream_max_retries == 1
    assert settings.effective_log_format == "json"


def test_settings_invalid_port_raises(monkeypatch):
    monkeypatch.setenv("PORT", "99999")
    with pytest.raises(ValidationError):
        Settings(_env_file=None)

    monkeypatch.setenv("PORT", "not-a-number")
    with pytest.raises(ValidationError):
        Settings(_env_file=None)


def test_logging_formatters_include_request_id():
    token = request_id_var.set("req-xyz-123")
    try:
        record = logging.LogRecord(
            name="cwb.test",
            level=logging.INFO,
            pathname=__file__,
            lineno=1,
            msg="hello %s",
            args=("world",),
            exc_info=None,
        )
        record.request_id = request_id_var.get()

        json_out = JsonLogFormatter().format(record)
        parsed = json.loads(json_out)
        assert parsed["level"] == "INFO"
        assert parsed["request_id"] == "req-xyz-123"
        assert parsed["message"] == "hello world"
        assert "timestamp" in parsed

        text_out = TextLogFormatter().format(record)
        assert "[req-xyz-123]" in text_out
        assert "hello world" in text_out
    finally:
        request_id_var.reset(token)


def test_openai_provider_sse_streaming_and_model_mapping():
    captured: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["url"] = str(request.url)
        captured["auth"] = request.headers.get("authorization")
        captured["body"] = json.loads(request.content.decode())
        sse = (
            'data: {"id":"1","choices":[{"index":0,"delta":{"role":"assistant","content":"Hello "}}]}\n\n'
            'data: {"id":"1","choices":[{"index":0,"delta":{"content":"world!"}}]}\n\n'
            "data: [DONE]\n\n"
        )
        return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, text=sse)

    async def run():
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        provider = OpenAIUpstreamProvider(
            base_url="http://upstream.local/v1",
            api_key="sk-test",
            default_model="gpt-4o-mini",
            model_map={"fast": "gpt-4o-mini-fast"},
            client=client,
        )
        req = _make_request(
            prompt="How are you?",
            context="Be concise.",
            model="fast",
            history=(Turn(Message("Hi", "", ()), "Hello!"),),
        )
        chunks = [chunk async for chunk in provider.stream(req)]
        await client.aclose()
        return chunks

    chunks = asyncio.run(run())
    assert chunks == ["Hello ", "world!"]
    assert captured["url"] == "http://upstream.local/v1/chat/completions"
    assert captured["auth"] == "Bearer sk-test"
    assert captured["body"]["model"] == "gpt-4o-mini-fast"
    assert captured["body"]["stream"] is True
    assert captured["body"]["messages"] == [
        {"role": "system", "content": "Be concise."},
        {"role": "user", "content": "Hi"},
        {"role": "assistant", "content": "Hello!"},
        {"role": "user", "content": "How are you?"},
    ]


def test_openai_provider_non_stream_json_fallback():
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"Content-Type": "application/json"},
            json={"choices": [{"message": {"role": "assistant", "content": "Full reply"}}]},
        )

    async def run():
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        provider = OpenAIUpstreamProvider(base_url="http://upstream.local/v1", client=client)
        chunks = [c async for c in provider.stream(_make_request())]
        await client.aclose()
        return chunks

    assert asyncio.run(run()) == ["Full reply"]


def test_openai_provider_retries_429_respecting_retry_after_and_503():
    attempts = 0
    sleep_calls: list[float] = []

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(
                429,
                headers={"Retry-After": "2"},
                json={"error": {"message": "Rate limited"}},
            )
        if attempts == 2:
            return httpx.Response(503, text="Service Unavailable")
        return httpx.Response(
            200,
            headers={"Content-Type": "text/event-stream"},
            text='data: {"choices":[{"delta":{"content":"recovered"}}]}\n\ndata: [DONE]\n\n',
        )

    async def fake_sleep(delay: float) -> None:
        sleep_calls.append(delay)

    async def run():
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        provider = OpenAIUpstreamProvider(
            base_url="http://upstream.local/v1",
            max_retries=3,
            retry_base_seconds=0.1,
            client=client,
        )
        orig_sleep = asyncio.sleep
        asyncio.sleep = fake_sleep  # type: ignore[assignment]
        try:
            chunks = [c async for c in provider.stream(_make_request())]
        finally:
            asyncio.sleep = orig_sleep  # type: ignore[assignment]
            await client.aclose()
        return chunks

    assert asyncio.run(run()) == ["recovered"]
    assert attempts == 3
    assert sleep_calls[0] == 2.0  # respected Retry-After: 2
    assert sleep_calls[1] >= 0.2  # exponential backoff on 2nd retry


def test_openai_provider_does_not_retry_after_first_token():
    attempts = 0

    class PartialStream(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b'data: {"choices":[{"delta":{"content":"first"}}]}\n\n'
            raise httpx.ReadError("connection dropped mid-stream")

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(
            200,
            headers={"Content-Type": "text/event-stream"},
            stream=PartialStream(),
        )

    async def run():
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        provider = OpenAIUpstreamProvider(
            base_url="http://upstream.local/v1",
            max_retries=3,
            retry_base_seconds=0.0,
            client=client,
        )
        received: list[str] = []
        with pytest.raises(ProviderError) as exc_info:
            async for chunk in provider.stream(_make_request()):
                received.append(chunk)
        await client.aclose()
        return received, exc_info.value

    received, err = asyncio.run(run())
    assert received == ["first"]
    assert attempts == 1  # must NOT retry after first token
    assert err.code == "connection"


@pytest.mark.parametrize(
    ("status_code", "expected_code"),
    [
        (401, "upstream_auth"),
        (403, "upstream_auth"),
        (404, "model_not_found"),
        (400, "invalid_request"),
        (429, "rate_limit"),
        (500, "upstream_error"),
    ],
)
def test_openai_provider_error_mapping(status_code: int, expected_code: str):
    def handler(_request: httpx.Request) -> httpx.Response:
        headers = {"Retry-After": "7"} if status_code == 429 else {}
        return httpx.Response(
            status_code,
            headers=headers,
            json={"error": {"message": f"err-{status_code}"}},
        )

    async def run():
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        provider = OpenAIUpstreamProvider(
            base_url="http://upstream.local/v1",
            max_retries=1,
            client=client,
        )
        with pytest.raises(ProviderError) as exc_info:
            async for _ in provider.stream(_make_request()):
                pass
        await client.aclose()
        return exc_info.value

    err = asyncio.run(run())
    assert err.code == expected_code
    assert f"err-{status_code}" in str(err)
    if status_code == 429:
        assert err.retry_after == 7


def test_openai_provider_list_models_cache_and_fallback():
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(
            200,
            json={"object": "list", "data": [{"id": "gpt-4o"}, {"id": "gpt-4o-mini"}]},
        )

    async def run():
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        provider = OpenAIUpstreamProvider(
            base_url="http://upstream.local/v1",
            models_cache_ttl_seconds=60.0,
            client=client,
        )
        first = await provider.list_models()
        second = await provider.list_models()
        await client.aclose()
        return first, second

    first, second = asyncio.run(run())
    assert first == ["gpt-4o", "gpt-4o-mini"]
    assert second == ["gpt-4o", "gpt-4o-mini"]
    assert calls == 1  # cached

    # Fallback on error
    def fail_handler(_request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("offline")

    async def run_fallback():
        client = httpx.AsyncClient(transport=httpx.MockTransport(fail_handler))
        provider = OpenAIUpstreamProvider(
            base_url="http://upstream.local/v1",
            models=("default", "custom-local"),
            client=client,
        )
        models = await provider.list_models()
        await client.aclose()
        return models

    assert asyncio.run(run_fallback()) == ["default", "custom-local"]


def test_openai_provider_supports_model_and_bridge_aclose():
    provider = OpenAIUpstreamProvider(
        base_url="http://upstream.local/v1",
        api_key="super-secret",
        models=("default", "gpt-4o-mini"),
        allow_any_model=False,
    )
    assert provider.supports_model("default") is True
    assert provider.supports_model("gpt-4o-mini") is True
    assert provider.supports_model("unknown-model") is False
    status = provider.status()
    assert status["ready"] is True
    assert status["has_api_key"] is True
    assert "super-secret" not in json.dumps(status)

    closed = False

    class ClosableProvider:
        name = "closable"
        models = ("default",)
        supports_files = False

        async def stream(self, request):
            yield "ok"

        async def aclose(self):
            nonlocal closed
            closed = True

    async def run_close():
        bridge = Bridge(ClosableProvider(), max_concurrent=1)
        await bridge.close()

    asyncio.run(run_close())
    assert closed is True


def test_openai_provider_connect_timeout_retries_and_maps_to_timeout():
    attempts = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        raise httpx.ConnectTimeout("connect timed out")

    async def run():
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        provider = OpenAIUpstreamProvider(
            base_url="http://upstream.local/v1",
            max_retries=3,
            retry_base_seconds=0.0,
            client=client,
        )
        with pytest.raises(ProviderError) as exc_info:
            async for _ in provider.stream(_make_request()):
                pass
        await client.aclose()
        return exc_info.value

    err = asyncio.run(run())
    assert attempts == 3
    assert err.code == "timeout"


def test_openai_provider_large_retry_after_fails_fast_without_sleeping():
    attempts = 0
    slept = False

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(
            429,
            headers={"Retry-After": "86400"},
            json={"error": {"message": "Daily quota exceeded"}},
        )

    async def fail_if_slept(_delay: float) -> None:
        nonlocal slept
        slept = True

    async def run():
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        provider = OpenAIUpstreamProvider(
            base_url="http://upstream.local/v1",
            max_retries=3,
            retry_base_seconds=0.0,
            client=client,
        )
        orig_sleep = asyncio.sleep
        asyncio.sleep = fail_if_slept  # type: ignore[assignment]
        try:
            with pytest.raises(ProviderError) as exc_info:
                async for _ in provider.stream(_make_request()):
                    pass
        finally:
            asyncio.sleep = orig_sleep  # type: ignore[assignment]
            await client.aclose()
        return exc_info.value

    err = asyncio.run(run())
    assert attempts == 1
    assert slept is False
    assert err.code == "rate_limit"
    assert err.retry_after == 86400


def test_openai_provider_sse_error_null_and_nonstream_200_error():
    def sse_null_handler(_request: httpx.Request) -> httpx.Response:
        sse = (
            'data: {"id":"1","choices":[{"delta":{"content":"hello"}}],"error":null}\n\n'
            "data: [DONE]\n\n"
        )
        return httpx.Response(200, headers={"Content-Type": "text/event-stream"}, text=sse)

    def nonstream_error_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"Content-Type": "application/json"},
            json={"error": {"message": "upstream exploded"}},
        )

    async def run_sse_null():
        client = httpx.AsyncClient(transport=httpx.MockTransport(sse_null_handler))
        provider = OpenAIUpstreamProvider(base_url="http://upstream.local/v1", client=client)
        chunks = [c async for c in provider.stream(_make_request())]
        await client.aclose()
        return chunks

    assert asyncio.run(run_sse_null()) == ["hello"]

    async def run_nonstream_err():
        client = httpx.AsyncClient(transport=httpx.MockTransport(nonstream_error_handler))
        provider = OpenAIUpstreamProvider(base_url="http://upstream.local/v1", client=client)
        with pytest.raises(ProviderError) as exc_info:
            async for _ in provider.stream(_make_request()):
                pass
        await client.aclose()
        return exc_info.value

    err = asyncio.run(run_nonstream_err())
    assert err.code == "upstream_error"
    assert "upstream exploded" in str(err)


def test_config_parse_str_dict_skips_none_and_empty_and_logging_level_fallback():
    from cwb.logging_config import configure_logging

    s_json = Settings(_env_file=None, upstream_model_map='{"gpt-4": null, "empty": "", "valid": "gpt-4o"}')
    assert s_json.upstream_model_map == {"valid": "gpt-4o"}

    s_dict = Settings(_env_file=None, upstream_model_map={"gpt-4": None, "empty": "  ", "ok": "llama3"})
    assert s_dict.upstream_model_map == {"ok": "llama3"}

    # Non-int uppercase logging attribute must fall back to logging.INFO without raising ValueError
    configure_logging(level="BASIC_FORMAT", log_format="text")
    assert logging.getLogger().level == logging.INFO


def test_bridge_remove_session_while_running_cleans_up_jobs():
    from cwb.provider import MockProvider

    async def run():
        bridge = Bridge(MockProvider(), max_concurrent=4)
        session = bridge.new()
        job = bridge.submit(session, Message("hi", "", ()), "default", 5.0)
        assert job.request_id in bridge.running
        assert job.request_id in bridge.jobs
        bridge.remove_session(session.id)
        assert session.id not in bridge.sessions
        await asyncio.sleep(0.1)
        assert job.request_id not in bridge.running
        assert job.request_id not in bridge.jobs
        await bridge.close()

    asyncio.run(run())


