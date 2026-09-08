"""Priority classification, token-bucket load shedding, and partition routing.

Phase 6+8 ingestion backpressure. Standard library only.

Priority classes:
    P0 - incident-critical (never shed)
    P1 - errors / HTTP 5xx (never shed)
    P2 - traces / spans (sampled at ``sample_p2`` when over capacity)
    P3 - normal logs / metrics (sampled at ``sample_p3`` when over capacity)
    P4 - debug (first to drop when over capacity)

See also: ``LoadShedder``, ``classify``, ``route``, ``hot_partition_report``.
"""

from __future__ import annotations

import hashlib
import random
import time

P0 = "P0"
P1 = "P1"
P2 = "P2"
P3 = "P3"
P4 = "P4"

PRIORITIES = (P0, P1, P2, P3, P4)

_CRITICAL_SEVERITIES = {"critical", "emergency", "fatal", "crit", "emerg", "alert"}
_ERROR_SEVERITIES = {"error", "err"}
_DEBUG_SEVERITIES = {"debug", "trace-verbose", "verbose"}
_TRACE_TYPES = {"trace", "span"}

_SEVERITY_KEYS = ("severity", "level", "log_level", "loglevel")
_STATUS_KEYS = ("status", "status_code", "http_status", "code")
_TRACE_ID_KEYS = ("trace_id", "traceId", "traceID")


def _norm(value) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return ""
    return str(value).strip().lower()


def _severity(event: dict) -> str:
    for key in _SEVERITY_KEYS:
        if event.get(key) is not None:
            text = _norm(event.get(key))
            if text:
                return text
    return ""


def _status(event: dict):
    for key in _STATUS_KEYS:
        value = event.get(key)
        if value is None or isinstance(value, bool):
            continue
        if isinstance(value, (int, float)):
            return value
        try:
            return int(str(value).strip())
        except (ValueError, TypeError):
            try:
                return float(str(value).strip())
            except (ValueError, TypeError):
                continue
    return None


def classify(event: dict) -> str:
    """Deterministically map an event dict to a priority class P0..P4.

    Precedence (highest wins):
      P0: severity critical/emergency (or fatal/alert) OR any incident flag
          (``incident`` / ``incident_flag`` / ``is_incident`` truthy).
      P1: severity error OR numeric status >= 500.
      P4: ``debug`` flag truthy OR severity debug. Debug only demotes
          P2/P3-grade traffic; it never overrides P0/P1.
      P2: ``type`` is trace/span.
      P3: default (logs, metrics, events, flows, k8s, anything else).
    """
    if not isinstance(event, dict):
        return P3
    severity = _severity(event)
    if severity in _CRITICAL_SEVERITIES:
        return P0
    if event.get("incident") or event.get("incident_flag") or event.get("is_incident"):
        return P0
    status = _status(event)
    if severity in _ERROR_SEVERITIES:
        return P1
    if status is not None and status >= 500:
        return P1
    if event.get("debug") or severity in _DEBUG_SEVERITIES:
        return P4
    if _norm(event.get("type")) in _TRACE_TYPES:
        return P2
    return P3


class LoadShedder:
    """Per-second token-bucket shedder with priority-aware sampling.

    * P0/P1 are always kept (never shed, even at 10x overload).
    * Under capacity everything is kept.
    * Over capacity: P4 is always dropped; P2 is admitted with
      probability ``sample_p2``; P3 with probability ``sample_p3``.
      Admitted-over-capacity decisions are reported as ``"sample"``,
      under-capacity/priority admissions as ``"keep"``.

    Time handling: token windows are whole seconds of the ``now``
    parameter (float, same basis as :func:`time.monotonic`). Pass an
    explicit ``now`` in tests for determinism; when ``now`` is None the
    wall clock (``time.monotonic()``) is used. No other wall-clock
    dependence exists in the logic.
    """

    def __init__(self, capacity_per_sec: float, sample_p2: float = 0.5,
                 sample_p3: float = 0.1, seed=None) -> None:
        if capacity_per_sec is None or capacity_per_sec <= 0:
            raise ValueError("capacity_per_sec must be > 0")
        if not 0.0 <= sample_p2 <= 1.0:
            raise ValueError("sample_p2 must be in [0, 1]")
        if not 0.0 <= sample_p3 <= 1.0:
            raise ValueError("sample_p3 must be in [0, 1]")
        self.capacity_per_sec = capacity_per_sec
        self.sample_p2 = sample_p2
        self.sample_p3 = sample_p3
        self._rng = random.Random(seed)
        self.kept = 0
        self.sampled = 0
        self.dropped = 0
        self.drop_reasons: dict = {}
        self._window = None
        self._used = 0

    @property
    def queue_depth(self) -> int:
        """Tokens consumed in the current window (backlog proxy)."""
        return self._used

    def _roll_window(self, now: float) -> None:
        window = int(now)
        if self._window is None or window != self._window:
            self._window = window
            self._used = 0

    def _note_drop(self, reason: str) -> None:
        self.dropped += 1
        self.drop_reasons[reason] = self.drop_reasons.get(reason, 0) + 1

    def decide(self, event: dict, now: float | None = None):
        """Return ``(action, reason)`` with action in keep|sample|drop."""
        ts = time.monotonic() if now is None else now
        self._roll_window(ts)
        prio = classify(event)
        if prio == P0 or prio == P1:
            self._used += 1
            self.kept += 1
            return ("keep", "%s_kept_priority" % prio)
        if self._used < self.capacity_per_sec:
            self._used += 1
            self.kept += 1
            return ("keep", "under_capacity")
        if prio == P4:
            reason = "shed_P4_over_capacity"
            self._note_drop(reason)
            return ("drop", reason)
        rate = self.sample_p2 if prio == P2 else self.sample_p3
        if self._rng.random() < rate:
            self._used += 1
            self.sampled += 1
            return ("sample", "sampled_%s_over_capacity" % prio)
        reason = "shed_%s_over_capacity" % prio
        self._note_drop(reason)
        return ("drop", reason)

    def snapshot(self) -> dict:
        """Point-in-time counters and metric values for exporters."""
        return {
            "queue_depth": self._used,
            "kept_total": self.kept,
            "sampled_total": self.sampled,
            "dropped_total": self.dropped,
            "drop_reasons": dict(self.drop_reasons),
            "capacity_per_sec": self.capacity_per_sec,
            "sample_p2": self.sample_p2,
            "sample_p3": self.sample_p3,
            "window": self._window,
            "counters": {
                "kept": self.kept,
                "sampled": self.sampled,
                "dropped": self.dropped,
            },
        }


def route(event: dict, n_partitions: int) -> int:
    """Stable partition for an event: sha256(tenant|service[|trace]) mod n.

    Tenant affinity comes first (``tenant_id`` + ``service_id``) so one
    tenant's data stays ordered per partition; ``trace_id`` (when
    present) spreads a tenant's spans while keeping each trace on one
    partition. Uses hashlib (stable across processes) rather than
    :func:`hash` (salted per process).
    """
    if not isinstance(n_partitions, int) or n_partitions < 1:
        raise ValueError("n_partitions must be a positive int")
    if not isinstance(event, dict):
        event = {}
    tenant = event.get("tenant_id", "")
    service = event.get("service_id", event.get("service", ""))
    tenant = "" if tenant is None else str(tenant)
    service = "" if service is None else str(service)
    key = tenant + "\x00" + service
    trace = None
    for tkey in _TRACE_ID_KEYS:
        if event.get(tkey):
            trace = str(event.get(tkey))
            break
    if trace:
        key += "\x00" + trace
    digest = hashlib.sha256(key.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") % n_partitions


def hot_partition_report(counts) -> list:
    """Return sorted partition ids whose count exceeds 2x the mean.

    Accepts a ``{partition: count}`` dict or a per-partition count list.
    Empty input or zero mean yields ``[]``.
    """
    if isinstance(counts, dict):
        items = list(counts.items())
    else:
        items = list(enumerate(counts))
    if not items:
        return []
    total = sum(c for _, c in items)
    mean = total / len(items)
    if mean <= 0:
        return []
    return sorted(p for p, c in items if c > 2 * mean)
