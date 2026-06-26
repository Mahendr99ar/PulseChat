"""
Token-bucket rate limiter, per user, in-memory.

Why token bucket over a fixed window counter: a fixed window (e.g. "max
60 messages per calendar minute") allows a burst of 120 messages right
across a minute boundary (60 at 0:59, 60 at 1:00). Token bucket smooths
this out -- tokens refill continuously at a constant rate, so the
effective max burst is bounded by bucket capacity regardless of where in
time it happens.

This is in-memory per-process, which is consistent with this server being
horizontally scaled and stateless w.r.t. WebSocket connections: rate
limiting here is "per connection's home instance," not globally
coordinated across instances. For a stricter global limit you'd back this
with Redis (INCR + TTL or a Lua-scripted token bucket) -- noted as a
Phase 3+ enhancement, not needed for correctness at this scale.
"""
from __future__ import annotations

import time
from dataclasses import dataclass


@dataclass
class _Bucket:
    tokens: float
    last_refill: float


class TokenBucketRateLimiter:
    def __init__(self, capacity: int, refill_per_second: float):
        self.capacity = capacity
        self.refill_per_second = refill_per_second
        self._buckets: dict[str, _Bucket] = {}

    def _refill(self, bucket: _Bucket, now: float) -> None:
        elapsed = now - bucket.last_refill
        bucket.tokens = min(self.capacity, bucket.tokens + elapsed * self.refill_per_second)
        bucket.last_refill = now

    def allow(self, key: str) -> bool:
        """Returns True and consumes one token if available, else False."""
        now = time.monotonic()
        bucket = self._buckets.get(key)
        if bucket is None:
            bucket = _Bucket(tokens=self.capacity, last_refill=now)
            self._buckets[key] = bucket
        else:
            self._refill(bucket, now)

        if bucket.tokens >= 1:
            bucket.tokens -= 1
            return True
        return False

    def reset(self, key: str) -> None:
        self._buckets.pop(key, None)
