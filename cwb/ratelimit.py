import math
import time
from collections import OrderedDict, deque
from dataclasses import dataclass

from fastapi import Request
from fastapi.responses import JSONResponse


@dataclass(frozen=True, slots=True)
class RateLimitResult:
    allowed: bool
    limit: int
    remaining: int
    retry_after: int


class SlidingWindowRateLimiter:
    """Per-key sliding-window rate limiter using monotonic timestamps."""

    def __init__(
        self,
        window_ms: int = 60_000,
        max_requests: int = 30,
        max_buckets: int = 10_000,
    ) -> None:
        self.window_seconds = max(0.1, window_ms / 1000.0)
        self.max_requests = max(1, max_requests)
        self.max_buckets = max(1, max_buckets)
        self._buckets: OrderedDict[str, deque[float]] = OrderedDict()
        self._last_prune: float = 0.0

    def check(self, key: str, now: float | None = None) -> RateLimitResult:
        current = time.monotonic() if now is None else now
        cutoff = current - self.window_seconds
        bucket = self._buckets.get(key)
        if bucket is None:
            bucket = deque()
            self._buckets[key] = bucket
        else:
            self._buckets.move_to_end(key)

        while bucket and bucket[0] <= cutoff:
            bucket.popleft()

        if len(bucket) >= self.max_requests:
            oldest = bucket[0]
            retry_after = max(1, math.ceil((oldest + self.window_seconds) - current))
            self._evict_and_prune(current, cutoff)
            return RateLimitResult(
                allowed=False,
                limit=self.max_requests,
                remaining=0,
                retry_after=retry_after,
            )

        bucket.append(current)
        remaining = max(0, self.max_requests - len(bucket))
        self._evict_and_prune(current, cutoff)
        return RateLimitResult(
            allowed=True,
            limit=self.max_requests,
            remaining=remaining,
            retry_after=0,
        )

    def _evict_and_prune(self, current: float, cutoff: float) -> None:
        while len(self._buckets) > self.max_buckets:
            self._buckets.popitem(last=False)
        if len(self._buckets) <= 1024:
            return
        if (current - self._last_prune) < (self.window_seconds / 2.0):
            return
        self._last_prune = current
        stale_keys = [k for k, q in self._buckets.items() if not q or q[-1] <= cutoff]
        for key in stale_keys:
            del self._buckets[key]


def client_ip_for(request: Request) -> str:
    if request.client and request.client.host:
        return request.client.host
    return "unknown"


def rate_limit_exceeded_response(result: RateLimitResult) -> JSONResponse:
    return JSONResponse(
        status_code=429,
        content={
            "error": {
                "message": "Rate limit exceeded. Please retry after the indicated delay.",
                "type": "rate_limit_error",
                "param": None,
                "code": "rate_limit_exceeded",
            }
        },
        headers={
            "Retry-After": str(result.retry_after),
            "X-RateLimit-Limit": str(result.limit),
            "X-RateLimit-Remaining": "0",
        },
    )
