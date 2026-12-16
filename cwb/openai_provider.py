import asyncio
import json
import logging
import math
import random
import time
from collections.abc import AsyncGenerator
from typing import Any

import httpx

from .config import Settings
from .provider import File, ProviderError, Request

logger = logging.getLogger(__name__)

RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})
MAX_RETRY_AFTER_SLEEP = 30.0


class OpenAIUpstreamProvider:
    """Provider forwarding Bridge requests to any OpenAI-compatible HTTP endpoint."""

    name = "openai"
    supports_files = False

    def __init__(
        self,
        *,
        base_url: str = "https://api.openai.com/v1",
        api_key: str = "",
        default_model: str = "gpt-4o-mini",
        models: tuple[str, ...] | list[str] | None = None,
        model_map: dict[str, str] | None = None,
        timeout_seconds: float = 120.0,
        max_retries: int = 3,
        retry_base_seconds: float = 0.5,
        allow_any_model: bool = True,
        models_cache_ttl_seconds: float = 60.0,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.default_model = default_model
        self.model_map: dict[str, str] = dict(model_map or {})
        self.timeout_seconds = max(1.0, float(timeout_seconds))
        self.max_retries = max(1, int(max_retries))
        self.retry_base_seconds = max(0.0, float(retry_base_seconds))
        self.allow_any_model = bool(allow_any_model)
        self.models_cache_ttl_seconds = max(0.0, float(models_cache_ttl_seconds))

        configured_models: list[str] = []
        if models:
            for item in models:
                if item and item not in configured_models:
                    configured_models.append(item)
        else:
            for item in ("default", default_model):
                if item and item not in configured_models:
                    configured_models.append(item)
        for alias in self.model_map:
            if alias and alias not in configured_models:
                configured_models.append(alias)
        self.models: tuple[str, ...] = tuple(configured_models)

        self._owns_client = client is None
        self._client: httpx.AsyncClient | None = client
        self._cached_models: list[str] | None = None
        self._cached_models_at: float = 0.0

    @classmethod
    def from_settings(cls, settings: Settings) -> "OpenAIUpstreamProvider":
        return cls(
            base_url=settings.upstream_base_url,
            api_key=settings.upstream_api_key,
            default_model=settings.upstream_default_model,
            models=settings.upstream_models or None,
            model_map=settings.upstream_model_map,
            timeout_seconds=settings.upstream_timeout_seconds,
            max_retries=settings.upstream_max_retries,
            retry_base_seconds=settings.upstream_retry_base_seconds,
            allow_any_model=settings.upstream_allow_any_model,
        )

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                timeout=httpx.Timeout(self.timeout_seconds, connect=10.0),
                trust_env=False,
            )
            self._owns_client = True
        return self._client

    def supports_model(self, model: str) -> bool:
        if self.allow_any_model:
            return bool(model and model.strip())
        return model in self.models or model in self.model_map

    def resolve_model(self, model: str) -> str:
        if model in self.model_map:
            return self.model_map[model]
        if model == "default":
            return self.default_model
        return model

    def _headers(self, accept: str = "text/event-stream") -> dict[str, str]:
        headers = {
            "Content-Type": "application/json",
            "Accept": accept,
        }
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        return headers

    @staticmethod
    def _build_messages(request: Request) -> list[dict[str, str]]:
        messages: list[dict[str, str]] = []
        if request.message.context:
            messages.append({"role": "system", "content": request.message.context})
        for turn in request.history:
            if turn.message.context and not request.message.context:
                messages.append({"role": "system", "content": turn.message.context})
            messages.append({"role": "user", "content": turn.message.prompt})
            messages.append({"role": "assistant", "content": turn.reply})
        messages.append({"role": "user", "content": request.message.prompt})
        return messages

    @staticmethod
    def _parse_retry_after(header_value: str | None) -> int | None:
        if not header_value:
            return None
        try:
            parsed = float(header_value.strip())
            if parsed < 0 or not math.isfinite(parsed):
                return None
            return math.ceil(parsed)
        except ValueError:
            return None

    def _max_retry_sleep(self) -> float:
        return min(MAX_RETRY_AFTER_SLEEP, self.timeout_seconds)

    def _compute_backoff(self, attempt: int, retry_after: int | None) -> float:
        if retry_after is not None:
            return min(float(retry_after), self._max_retry_sleep())
        if self.retry_base_seconds <= 0:
            return 0.0
        return self.retry_base_seconds * (2**attempt) + random.uniform(0.0, 0.25)

    @staticmethod
    def _extract_error_message(status_code: int, body_text: str) -> str:
        try:
            payload = json.loads(body_text)
            if isinstance(payload, dict):
                err = payload.get("error")
                if isinstance(err, dict) and isinstance(err.get("message"), str):
                    return err["message"]
                if isinstance(payload.get("detail"), str):
                    return payload["detail"]
        except ValueError:
            pass
        snippet = body_text.strip()[:300]
        return snippet or f"Upstream returned HTTP {status_code}."

    def _map_http_error(
        self, status_code: int, body_text: str, retry_after: int | None
    ) -> ProviderError:
        message = self._extract_error_message(status_code, body_text)
        if status_code in {401, 403}:
            return ProviderError("upstream_auth", message)
        if status_code == 404:
            return ProviderError("model_not_found", message)
        if status_code in {400, 422}:
            return ProviderError("invalid_request", message)
        if status_code == 429:
            return ProviderError("rate_limit", message, retry_after=retry_after)
        return ProviderError("upstream_error", message, retry_after=retry_after)

    async def stream(self, request: Request) -> AsyncGenerator[str | File, None]:
        client = self._get_client()
        url = f"{self.base_url}/chat/completions"
        payload = {
            "model": self.resolve_model(request.model),
            "messages": self._build_messages(request),
            "stream": True,
        }

        for attempt in range(self.max_retries):
            yielded_any = False
            try:
                async with client.stream(
                    "POST",
                    url,
                    headers=self._headers("text/event-stream"),
                    json=payload,
                ) as response:
                    if response.status_code >= 400:
                        body = (await response.aread()).decode("utf-8", errors="replace")
                        retry_after = self._parse_retry_after(response.headers.get("Retry-After"))
                        if (
                            response.status_code in RETRYABLE_STATUS_CODES
                            and attempt + 1 < self.max_retries
                        ):
                            if retry_after is not None and retry_after > self._max_retry_sleep():
                                raise self._map_http_error(response.status_code, body, retry_after)
                            delay = self._compute_backoff(attempt, retry_after)
                            logger.warning(
                                "Upstream HTTP %s (attempt %s/%s); retrying in %.2fs",
                                response.status_code,
                                attempt + 1,
                                self.max_retries,
                                delay,
                            )
                            await asyncio.sleep(delay)
                            continue
                        raise self._map_http_error(response.status_code, body, retry_after)

                    content_type = response.headers.get("content-type", "").lower()
                    if "text/event-stream" in content_type:
                        async for raw_line in response.aiter_lines():
                            line = raw_line.strip()
                            if not line or line.startswith(":"):
                                continue
                            if not line.startswith("data:"):
                                continue
                            data = line[5:].strip()
                            if not data:
                                continue
                            if data == "[DONE]":
                                return
                            try:
                                chunk = json.loads(data)
                            except ValueError as exc:
                                raise ProviderError(
                                    "upstream_error", f"Invalid JSON in upstream SSE stream: {exc}"
                                ) from exc
                            if isinstance(chunk, dict) and chunk.get("error"):
                                err = chunk["error"]
                                msg = (
                                    err.get("message", str(err))
                                    if isinstance(err, dict)
                                    else str(err)
                                )
                                raise ProviderError("upstream_error", msg)
                            choices = chunk.get("choices") if isinstance(chunk, dict) else None
                            if isinstance(choices, list):
                                for choice in choices:
                                    if not isinstance(choice, dict):
                                        continue
                                    delta = choice.get("delta")
                                    if isinstance(delta, dict):
                                        content = delta.get("content")
                                        if isinstance(content, str) and content:
                                            yielded_any = True
                                            yield content
                        return

                    # Non-streaming JSON fallback
                    raw_body = await response.aread()
                    try:
                        parsed = json.loads(raw_body.decode("utf-8", errors="replace"))
                    except ValueError as exc:
                        raise ProviderError(
                            "upstream_error", f"Invalid JSON from upstream: {exc}"
                        ) from exc
                    if isinstance(parsed, dict) and parsed.get("error"):
                        err = parsed["error"]
                        msg = (
                            err.get("message", str(err))
                            if isinstance(err, dict)
                            else str(err)
                        )
                        raise ProviderError("upstream_error", msg)
                    choices = parsed.get("choices") if isinstance(parsed, dict) else None
                    if isinstance(choices, list) and choices:
                        message_obj = choices[0].get("message") if isinstance(choices[0], dict) else None
                        if isinstance(message_obj, dict):
                            content = message_obj.get("content")
                            if isinstance(content, str) and content:
                                yielded_any = True
                                yield content
                    return

            except ProviderError:
                raise
            except (
                httpx.ConnectError,
                httpx.TimeoutException,
                httpx.RemoteProtocolError,
                httpx.ReadError,
            ) as exc:
                if not yielded_any and attempt + 1 < self.max_retries:
                    delay = self._compute_backoff(attempt, None)
                    logger.warning(
                        "Upstream network error (%s, attempt %s/%s); retrying in %.2fs",
                        type(exc).__name__,
                        attempt + 1,
                        self.max_retries,
                        delay,
                    )
                    await asyncio.sleep(delay)
                    continue
                if isinstance(exc, httpx.TimeoutException):
                    raise ProviderError("timeout", f"Upstream request timed out: {exc}") from exc
                raise ProviderError("connection", f"Upstream connection error: {exc}") from exc
            except httpx.HTTPError as exc:
                raise ProviderError("connection", f"Upstream HTTP error: {exc}") from exc

    async def list_models(self) -> list[str]:
        now = time.monotonic()
        if (
            self._cached_models is not None
            and self.models_cache_ttl_seconds > 0
            and (now - self._cached_models_at) < self.models_cache_ttl_seconds
        ):
            return list(self._cached_models)

        client = self._get_client()
        url = f"{self.base_url}/models"
        try:
            response = await client.get(url, headers=self._headers("application/json"))
            response.raise_for_status()
            payload = response.json()
            data = payload.get("data") if isinstance(payload, dict) else None
            if isinstance(data, list):
                ids = [
                    str(item["id"])
                    for item in data
                    if isinstance(item, dict) and item.get("id")
                ]
                if ids:
                    self._cached_models = ids
                    self._cached_models_at = now
                    return list(ids)
        except Exception as exc:
            logger.debug("Failed to fetch upstream /models; falling back to configured models: %s", exc)
        return list(self.models)

    def status(self) -> dict[str, Any]:
        return {
            "ready": True,
            "provider": self.name,
            "base_url": self.base_url,
            "default_model": self.default_model,
            "allow_any_model": self.allow_any_model,
            "has_api_key": bool(self.api_key),
        }

    async def aclose(self) -> None:
        if self._client is not None and self._owns_client:
            await self._client.aclose()
            self._client = None
