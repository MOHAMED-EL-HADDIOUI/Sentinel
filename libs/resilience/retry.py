"""Retry with exponential backoff + jitter, and a per-key token-bucket limiter.

Idempotency contract (read this before retrying side effects):

- ``with_retry`` retries **only** exceptions for which ``retryable(exc)`` is
  true, up to ``tries`` total attempts. It cannot know whether a failed
  call took effect remotely, so retrying a non-idempotent operation can
  execute the side effect twice.
- Callers MUST attach idempotency keys (e.g. an ``idempotency-key`` header)
  for any operation with side effects, or pass ``idempotent=False`` — in
  which case a retryable failure after the first attempt raises
  :class:`UnsafeRetry` instead of retrying, forcing the caller to reconcile
  before proceeding.
"""
from __future__ import annotations

import random
import threading
import time


class UnsafeRetry(Exception):
    """A retry was refused because the operation is not known-idempotent."""

    def __init__(self, message: str, last_error: Exception | None = None):
        self.last_error = last_error
        super().__init__(message)


def with_retry(fn, tries: int = 3, base_s: float = 0.1, cap_s: float = 5.0,
               jitter_s: float = 0.05, retryable=lambda e: True,
               sleep=time.sleep, idempotent: bool = True, rand=None):
    """Call ``fn()`` with exponential backoff.

    - ``tries``: total attempts including the first (``tries=1`` = no retry).
    - Wait before retry ``n`` (0-based): ``min(cap_s, base_s * 2**n)`` plus
      uniform jitter in ``[-jitter_s, +jitter_s]`` (floored at 0).
    - Only exceptions matching ``retryable(exc)`` (default: all) are
      retried; others propagate immediately.
    - ``sleep`` / ``rand`` are injectable for deterministic tests
      (defaults: ``time.sleep`` / ``random.uniform``).
    """
    if tries < 1:
        raise ValueError("tries must be >= 1")
    if base_s < 0 or cap_s < 0 or jitter_s < 0:
        raise ValueError("base_s, cap_s and jitter_s must be >= 0")
    if retryable is None:
        retryable = lambda e: True
    if sleep is None:
        sleep = time.sleep
    rand = rand if rand is not None else random.uniform
    last: Exception | None = None
    for attempt in range(tries):
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001 - filter is caller-controlled
            last = exc
            if not retryable(exc):
                raise
            if attempt >= tries - 1:
                raise
            if not idempotent:
                raise UnsafeRetry(
                    f"refusing to retry non-idempotent operation after "
                    f"{type(exc).__name__}: {exc}",
                    last_error=exc,
                ) from exc
            delay = min(cap_s, base_s * (2.0 ** attempt))
            if jitter_s > 0:
                delay = max(0.0, delay + rand(-jitter_s, jitter_s))
            sleep(delay)
    raise last  # pragma: no cover - loop always returns or raises


class RateLimiter:
    """Per-key token-bucket limiter: ``allow(key) -> (bool, retry_after_s)``.

    Each key gets an independent bucket holding up to ``burst`` tokens,
    refilled at ``rate_per_sec``. A new key starts full, so short bursts
    pass and sustained over-rate calls are denied with a ``retry_after_s``
    hint (429-style). ``clock`` is an injectable ``() -> float``.
    """

    def __init__(self, rate_per_sec: float, burst: int, clock=time.monotonic):
        if rate_per_sec <= 0:
            raise ValueError("rate_per_sec must be > 0")
        if burst < 1:
            raise ValueError("burst must be >= 1")
        self.rate_per_sec = float(rate_per_sec)
        self.burst = int(burst)
        self._clock = clock if clock is not None else time.monotonic
        self._lock = threading.Lock()
        self._buckets: dict = {}  # key -> [tokens, last_timestamp]

    def allow(self, key: str = "default") -> tuple[bool, float]:
        now = self._clock()
        with self._lock:
            tokens, last = self._buckets.get(key, (float(self.burst), now))
            elapsed = max(0.0, now - last)
            tokens = min(float(self.burst), tokens + elapsed * self.rate_per_sec)
            if tokens >= 1.0:
                self._buckets[key] = [tokens - 1.0, now]
                return True, 0.0
            retry_after = (1.0 - tokens) / self.rate_per_sec
            self._buckets[key] = [tokens, now]
            return False, max(0.0, retry_after)

    def snapshot(self, key: str = "default") -> dict:
        now = self._clock()
        with self._lock:
            tokens, last = self._buckets.get(key, (float(self.burst), now))
            elapsed = max(0.0, now - last)
            tokens = min(float(self.burst), tokens + elapsed * self.rate_per_sec)
            return {"key": key, "tokens": tokens, "burst": self.burst,
                    "rate_per_sec": self.rate_per_sec}
