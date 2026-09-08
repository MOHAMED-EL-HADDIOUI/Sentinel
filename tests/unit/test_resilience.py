"""Unit tests for libs/resilience + libs/sentinel_obs + docs/internal-slos.md."""
import importlib
import pathlib
import sys

import httpx
import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2]))

from libs.resilience.breaker import (
    CLOSED,
    HALF_OPEN,
    OPEN,
    CircuitBreaker,
    CircuitOpen,
)
from libs.resilience.http import ResilientClient, ResilientHTTPError
from libs.resilience.retry import RateLimiter, UnsafeRetry, with_retry

ROOT = pathlib.Path(__file__).resolve().parents[2]


def boom():
    raise RuntimeError("fail")


# --- breaker ---

def test_breaker_opens_after_threshold():
    b = CircuitBreaker("t", threshold=3, reset_s=60)
    assert b.state == CLOSED
    for _ in range(2):
        with pytest.raises(RuntimeError):
            b.call(boom)
        assert b.state == CLOSED
    with pytest.raises(RuntimeError):
        b.call(boom)
    assert b.state == OPEN
    with pytest.raises(CircuitOpen):
        b.call(lambda: "never runs")
    c = b.counters
    assert c["calls"] == 4 and c["opens"] == 1 and c["rejects"] == 1


def test_breaker_half_open_probe_and_close_on_success():
    t = [100.0]
    b = CircuitBreaker("t", threshold=1, reset_s=60, clock=lambda: t[0])
    with pytest.raises(RuntimeError):
        b.call(boom)
    assert b.state == OPEN
    t[0] += 30.0
    with pytest.raises(CircuitOpen):  # reset window not elapsed
        b.call(lambda: "x")
    assert b.state == OPEN
    t[0] += 31.0  # 61s elapsed -> half-open probe admitted
    assert b.call(lambda: "ok") == "ok"
    assert b.state == CLOSED
    assert b.consecutive_failures == 0


def test_breaker_half_open_single_probe_and_reopen_on_failure():
    t = [0.0]
    b = CircuitBreaker("t", threshold=1, reset_s=10, clock=lambda: t[0])
    with pytest.raises(ValueError):
        b.call(lambda: (_ for _ in ()).throw(ValueError("down")))
    assert b.state == OPEN
    t[0] += 11.0
    with pytest.raises(ValueError):  # probe fails -> back to OPEN
        b.call(lambda: (_ for _ in ()).throw(ValueError("still down")))
    assert b.state == OPEN
    assert b.counters["half_open_probes"] == 1


# --- retry ---

def test_retry_honors_tries_and_backoff_bounds():
    calls = []
    sleeps = []

    def fn():
        calls.append(1)
        raise RuntimeError("down")

    with pytest.raises(RuntimeError):
        with_retry(fn, tries=3, base_s=0.1, cap_s=5.0, jitter_s=0.05,
                   sleep=sleeps.append)
    assert len(calls) == 3
    assert len(sleeps) == 2
    # attempt n waits min(cap, base*2**n) +/- jitter
    assert 0.05 <= sleeps[0] <= 0.15
    assert 0.15 <= sleeps[1] <= 0.25


def test_retry_cap_and_success():
    sleeps = []
    with pytest.raises(RuntimeError):
        with_retry(boom, tries=2, base_s=10.0, cap_s=5.0, jitter_s=0.0,
                   sleep=sleeps.append)
    assert sleeps == [5.0]
    n = {"i": 0}

    def flaky():
        n["i"] += 1
        if n["i"] < 3:
            raise RuntimeError("flaky")
        return "fine"

    assert with_retry(flaky, tries=3, base_s=0.0, jitter_s=0.0,
                      sleep=lambda s: None) == "fine"
    assert n["i"] == 3


def test_retry_retryable_filter_and_unsafe():
    class Retryable(Exception):
        pass

    class Fatal(Exception):
        pass

    calls = {"n": 0}

    def fatal():
        calls["n"] += 1
        raise Fatal("nope")

    with pytest.raises(Fatal):
        with_retry(fatal, tries=5, retryable=lambda e: isinstance(e, Retryable),
                   sleep=lambda s: None)
    assert calls["n"] == 1  # non-retryable propagates immediately

    calls2 = {"n": 0}

    def down():
        calls2["n"] += 1
        raise Retryable("down")

    with pytest.raises(UnsafeRetry) as ei:
        with_retry(down, tries=3, idempotent=False, sleep=lambda s: None)
    assert calls2["n"] == 1  # no blind retry of unknown-outcome side effect
    assert isinstance(ei.value.last_error, Retryable)


# --- limiter ---

def test_limiter_burst_then_deny_with_retry_after():
    t = [0.0]
    lim = RateLimiter(rate_per_sec=2.0, burst=3, clock=lambda: t[0])
    assert lim.allow("k") == (True, 0.0)
    assert lim.allow("k") == (True, 0.0)
    assert lim.allow("k") == (True, 0.0)
    ok, retry_after = lim.allow("k")
    assert ok is False and retry_after > 0  # ~0.5s for 1 token at 2/s
    assert 0.4 < retry_after < 0.6
    assert lim.allow("other-key") == (True, 0.0)  # per-key buckets
    t[0] += 1.0  # refill 2 tokens
    assert lim.allow("k") == (True, 0.0)


# --- http client ---

def _client(handler, **kw):
    transport = httpx.MockTransport(handler)
    raw = httpx.Client(transport=transport, base_url="http://test")
    return ResilientClient("http://test", client=raw, **kw)


def test_client_injects_request_id():
    seen = {}

    def handler(request: httpx.Request):
        seen["rid"] = request.headers.get("x-request-id")
        return httpx.Response(200, json={"ok": True})

    rc = _client(handler)
    resp = rc.request("GET", "/ping")
    assert resp.status_code == 200
    assert seen["rid"]  # uuid hex injected
    resp2 = rc.request("GET", "/ping", headers={"x-request-id": "keep-me"})
    assert resp2.status_code == 200
    assert seen["rid"] == "keep-me"  # caller-supplied preserved


def test_client_maps_connect_error_to_structured_dict():
    def handler(request: httpx.Request):
        raise httpx.ConnectError("refused")

    rc = _client(handler)
    with pytest.raises(ResilientHTTPError) as ei:
        rc.request("GET", "/down")
    d = ei.value.to_dict()
    assert set(("code", "message", "retryable")) <= set(d)
    assert d["retryable"] is True


def test_client_connect_refused_structured_dict():
    raw = httpx.Client(base_url="http://127.0.0.1:1", timeout=1.0)
    rc = ResilientClient("http://127.0.0.1:1", client=raw)
    try:
        with pytest.raises(ResilientHTTPError) as ei:
            rc.request("GET", "/down")
    finally:
        raw.close()
    d = ei.value.to_dict()
    assert set(("code", "message", "retryable")) <= set(d)
    assert d["retryable"] is True


def test_client_timeout_retry_only_when_replay_safe():
    state = {"n": 0}

    def handler(request: httpx.Request):
        state["n"] += 1
        if state["n"] == 1:
            raise httpx.TimeoutException("slow")
        return httpx.Response(200, json={"ok": True})

    rc = _client(handler)
    assert rc.request("GET", "/x").status_code == 200  # GET: 1 retry
    assert state["n"] == 2

    state["n"] = 0
    with pytest.raises(ResilientHTTPError) as ei:
        rc.request("POST", "/x")  # POST w/o key: no retry
    assert state["n"] == 1
    assert ei.value.code == "TIMEOUT" and ei.value.retryable is True

    state["n"] = 0
    resp = rc.request("POST", "/x", headers={"idempotency-key": "k-1"})
    assert resp.status_code == 200 and state["n"] == 2  # key present: retry ok


def test_client_breaker_and_limiter_integration():
    b = CircuitBreaker("http", threshold=1, reset_s=60)

    def handler(request: httpx.Request):
        raise httpx.ConnectError("down")

    rc = _client(handler, breaker=b)
    with pytest.raises(ResilientHTTPError):
        rc.request("GET", "/a")
    assert b.state == OPEN
    with pytest.raises(ResilientHTTPError) as ei:
        rc.request("GET", "/a")
    assert ei.value.code == "CIRCUIT_OPEN"

    t = [0.0]
    lim = RateLimiter(rate_per_sec=1.0, burst=1, clock=lambda: t[0])

    def ok_handler(request: httpx.Request):
        return httpx.Response(200, json={"ok": True})

    rc2 = _client(ok_handler, limiter=lim)
    assert rc2.request("GET", "/a").status_code == 200
    with pytest.raises(ResilientHTTPError) as ei2:
        rc2.request("GET", "/a")
    assert ei2.value.code == "RATE_LIMITED" and ei2.value.status_code == 429


# --- metrics ---

def test_sentinel_metrics_exist_and_reimport_safe():
    import libs.sentinel_obs.metrics as m

    for name in (
        "sentinel_api_latency", "sentinel_error_rate",
        "sentinel_detection_latency", "sentinel_incident_latency",
        "sentinel_rca_latency", "sentinel_ai_latency",
        "sentinel_remediation_success", "sentinel_false_positive_rate",
        "sentinel_ingest_rate", "sentinel_event_drop_rate",
    ):
        assert hasattr(m, name), name
    assert hasattr(m, "ALL_METRICS"), "ALL_METRICS"
    for name in (
        "sentinel_api_latency", "sentinel_error_rate",
        "sentinel_detection_latency", "sentinel_incident_latency",
        "sentinel_rca_latency", "sentinel_ai_latency",
        "sentinel_remediation_success", "sentinel_false_positive_rate",
        "sentinel_ingest_rate", "sentinel_event_drop_rate",
    ):
        assert name in m.ALL_METRICS, name
    m.sentinel_api_latency.labels(route="/health").observe(0.01)
    m.sentinel_error_rate.labels(route="/health", code="500").inc()
    m.sentinel_remediation_success.labels(result="success").inc()
    m.sentinel_event_drop_rate.labels(reason="overload").inc()
    m.sentinel_false_positive_rate.set(0.01)
    m.sentinel_ingest_rate.inc()
    importlib.reload(m)  # must not raise duplicate-registration
    assert hasattr(m, "sentinel_api_latency")


# --- SLO doc ---

def test_slo_doc_has_targets_and_policy():
    p = ROOT / "docs" / "internal-slos.md"
    assert p.exists()
    text = p.read_text(encoding="utf-8")
    assert "```yaml" in text
    for slo in ("ingestion", "api", "incident", "stream"):
        assert slo in text.lower()
    assert text.count("99.9%") >= 4
    assert "targets, not guarantees" in text.lower()
    assert "14.4" in text and "6x" in text
    assert "error" in text.lower() and "budget" in text.lower()
