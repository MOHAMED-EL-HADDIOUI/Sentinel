"""Circuit breaker (stdlib only).

States: CLOSED -> OPEN -> HALF_OPEN -> CLOSED (on probe success) or OPEN (on probe failure).

- CLOSED: calls pass through; ``threshold`` consecutive failures trip OPEN.
- OPEN: calls raise :class:`CircuitOpen` immediately until ``reset_s`` elapses.
- HALF_OPEN: exactly one probe call is admitted after ``reset_s``; a second
  concurrent call while the probe is in flight is rejected with CircuitOpen.

``clock`` is an injectable ``() -> float`` (defaults to ``time.monotonic``)
so tests can drive time deterministically.
"""
from __future__ import annotations

import threading
import time

CLOSED = "CLOSED"
OPEN = "OPEN"
HALF_OPEN = "HALF_OPEN"


class CircuitOpen(Exception):
    """Raised when the breaker is open (or a half-open probe is in flight)."""

    def __init__(self, name: str, state: str = OPEN, message: str | None = None):
        self.name = name
        self.state = state
        super().__init__(message or f"circuit '{name}' is {state}")


class CircuitBreaker:
    def __init__(self, name: str, threshold: int = 3, reset_s: float = 60.0,
                 clock=time.monotonic):
        if threshold < 1:
            raise ValueError("threshold must be >= 1")
        if reset_s <= 0:
            raise ValueError("reset_s must be > 0")
        self.name = name
        self.threshold = threshold
        self.reset_s = reset_s
        self._clock = clock if clock is not None else time.monotonic
        self._lock = threading.Lock()
        self._state = CLOSED
        self._consecutive_failures = 0
        self._opened_at: float | None = None
        self._probe_in_flight = False
        self._counters = {
            "calls": 0,
            "successes": 0,
            "failures": 0,
            "opens": 0,
            "half_open_probes": 0,
            "rejects": 0,
        }

    @property
    def state(self) -> str:
        with self._lock:
            return self._state

    @property
    def consecutive_failures(self) -> int:
        with self._lock:
            return self._consecutive_failures

    @property
    def failures(self) -> int:
        """Alias of consecutive_failures (spec name)."""
        with self._lock:
            return self._consecutive_failures

    @property
    def counters(self) -> dict:
        with self._lock:
            return dict(self._counters)

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "name": self.name,
                "state": self._state,
                "consecutive_failures": self._consecutive_failures,
                "threshold": self.threshold,
                "reset_s": self.reset_s,
                "opened_at": self._opened_at,
                "counters": dict(self._counters),
            }

    def reset(self) -> None:
        """Force the breaker back to CLOSED (operator / test escape hatch)."""
        with self._lock:
            self._state = CLOSED
            self._consecutive_failures = 0
            self._opened_at = None
            self._probe_in_flight = False

    def call(self, fn, *args, **kwargs):
        """Run ``fn(*args, **kwargs)`` guarded by the breaker."""
        now = self._clock()
        with self._lock:
            self._counters["calls"] += 1
            if self._state == OPEN:
                if self._opened_at is not None and (now - self._opened_at) >= self.reset_s:
                    self._state = HALF_OPEN
                    self._probe_in_flight = True
                    self._counters["half_open_probes"] += 1
                else:
                    self._counters["rejects"] += 1
                    raise CircuitOpen(self.name, OPEN)
            elif self._state == HALF_OPEN:
                if self._probe_in_flight:
                    self._counters["rejects"] += 1
                    raise CircuitOpen(self.name, HALF_OPEN)
                self._probe_in_flight = True
                self._counters["half_open_probes"] += 1
        try:
            result = fn(*args, **kwargs)
        except Exception:
            with self._lock:
                self._counters["failures"] += 1
                if self._state == HALF_OPEN:
                    self._state = OPEN
                    self._opened_at = self._clock()
                    self._counters["opens"] += 1
                else:
                    self._consecutive_failures += 1
                    if self._consecutive_failures >= self.threshold:
                        self._state = OPEN
                        self._opened_at = self._clock()
                        self._counters["opens"] += 1
                self._probe_in_flight = False
            raise
        with self._lock:
            self._counters["successes"] += 1
            self._consecutive_failures = 0
            self._state = CLOSED
            self._opened_at = None
            self._probe_in_flight = False
        return result

    __call__ = call
