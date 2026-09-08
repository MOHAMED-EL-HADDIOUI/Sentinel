"""Phase 26: notification reliability tests (local http.server capture).

Covers: dedup suppression, retry-on-flaky -> SENT attempts=2, always-fail ->
DLQ after 3 attempts, idempotency_key repeats, per-channel rate limit buckets,
channel health, and the new delivery/channel endpoints.
"""
import importlib.util
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest
from fastapi.testclient import TestClient

SERVICE_PATH = os.path.normpath(
    os.path.join(os.path.dirname(__file__), "..", "..", "services", "notification-service", "main.py")
)


def load_service():
    spec = importlib.util.spec_from_file_location("notify_reliability_main", SERVICE_PATH)
    mod = importlib.util.module_from_spec(spec)
    sys.modules["notify_reliability_main"] = mod
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture()
def prog_server():
    """Local HTTP server with programmable per-path behavior.

    state = {"hits": {path: count}, "fail_first_n": {path: n}, "always_fail": set(paths)}
    """
    state = {"hits": {}, "fail_first_n": {}, "always_fail": set()}

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            length = int(self.headers.get("Content-Length", 0) or 0)
            if length:
                self.rfile.read(length)
            path = self.path
            state["hits"][path] = state["hits"].get(path, 0) + 1
            n = state["hits"][path]
            if path in state["always_fail"] or n <= state["fail_first_n"].get(path, 0):
                self.send_response(500)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(b'{"error":"boom"}')
            else:
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(b'{"ok": true}')

        def log_message(self, *args):
            pass

    srv = HTTPServer(("127.0.0.1", 0), Handler)
    port = srv.server_address[1]
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{port}", state
    srv.shutdown()
    thread.join(timeout=5)


@pytest.fixture()
def mod():
    m = load_service()
    # Fake clock: backoff sleeps advance time so token buckets refill,
    # exactly as real +2s/+8s delays would in production (but instant).
    clock = [time.time()]
    m.NOW_FN = lambda: clock[0]

    def _sleep(s):
        clock[0] += s

    m.SLEEP_FN = _sleep
    m.reset_reliability_state()
    return m


def _body(base, text, **kw):
    payload = {
        "severity": "info",
        "team": "sre",
        "service": "api",
        "text": text,
        "channels": {"slack_url": f"{base}/slack"},
    }
    payload.update(kw)
    return payload


def test_dedup_suppresses_resend(prog_server, mod):
    base, state = prog_server
    client = TestClient(mod.app)
    body = _body(base, "dedup-msg-1")

    r1 = client.post("/v1/notify", json=body)
    assert r1.status_code == 200, r1.text
    r2 = client.post("/v1/notify", json=body)
    assert r2.status_code == 200, r2.text

    assert state["hits"].get("/slack") == 1  # no resend on duplicate
    assert len(mod.DELIVERIES) == 1
    d1 = r1.json()["channels"]["slack"]
    d2 = r2.json()["channels"]["slack"]
    assert d1["status"] == "ok"
    assert d2.get("deduped") is True
    assert d2["delivery_id"] == d1["delivery_id"]
    assert r2.json()["delivery_ids"]["slack"] == d1["delivery_id"]


def test_flaky_endpoint_retries_to_sent(prog_server, mod):
    base, state = prog_server
    state["fail_first_n"]["/flaky"] = 1
    client = TestClient(mod.app)
    body = _body(base, "flaky-msg-1")
    body["channels"]["slack_url"] = f"{base}/flaky"

    r = client.post("/v1/notify", json=body)
    assert r.status_code == 200, r.text
    assert state["hits"]["/flaky"] == 2

    rec = mod.DELIVERIES[-1]
    assert rec["status"] == "SENT"
    assert rec["attempts"] == 2
    assert rec["channel"] == "slack"
    assert rec["last_error"] is None
    assert r.json()["channels"]["slack"]["status"] == "ok"


def test_always_fail_goes_to_dlq(prog_server, mod):
    base, state = prog_server
    state["always_fail"].add("/dead")
    client = TestClient(mod.app)
    body = _body(base, "dlq-msg-1")
    body["channels"]["slack_url"] = f"{base}/dead"

    r = client.post("/v1/notify", json=body)
    assert r.status_code == 200, r.text  # never a 500
    assert state["hits"]["/dead"] == 3  # 3 attempts then DLQ

    rec = mod.DELIVERIES[-1]
    assert rec["status"] == "DLQ"
    assert rec["attempts"] == 3
    assert rec["last_error"]
    assert r.json()["channels"]["slack"]["status"] == "error"

    # GET /v1/deliveries?status= filter
    f = client.get("/v1/deliveries", params={"status": "DLQ"})
    assert f.status_code == 200
    assert any(d["id"] == rec["id"] for d in f.json()["deliveries"])
    # GET /v1/deliveries (unfiltered) contains it too
    all_r = client.get("/v1/deliveries")
    assert any(d["id"] == rec["id"] for d in all_r.json()["deliveries"])
    # GET /v1/deliveries/{id}
    one = client.get(f"/v1/deliveries/{rec['id']}")
    assert one.status_code == 200
    assert one.json()["id"] == rec["id"]
    assert one.json()["status"] == "DLQ"
    # unknown id -> 404
    assert client.get("/v1/deliveries/no-such-id").status_code == 404


def test_idempotency_key_repeat_returns_same_id(prog_server, mod):
    base, state = prog_server
    client = TestClient(mod.app)
    body = _body(base, "idem-msg-1", idempotency_key="key-123")

    r1 = client.post("/v1/notify", json=body)
    r2 = client.post("/v1/notify", json=body)
    assert r1.status_code == 200 and r2.status_code == 200
    assert state["hits"].get("/slack") == 1  # second request resent nothing
    assert r2.json().get("idempotent") is True
    assert r2.json()["delivery_ids"] == r1.json()["delivery_ids"]
    assert len(mod.DELIVERIES) == 1


def test_rate_limit_buckets(prog_server, mod):
    base, state = prog_server
    client = TestClient(mod.app)

    # empty bucket: refill disabled via rate 0 -> no send, RETRYING with reason
    mod.RATE_LIMITS["slack"] = 0.0
    body = _body(base, "ratelimit-msg-1")
    r = client.post("/v1/notify", json=body)
    assert r.status_code == 200, r.text
    assert state["hits"].get("/slack", 0) == 0  # nothing sent

    rec = mod.DELIVERIES[-1]
    assert rec["status"] == "RETRYING"
    assert rec["attempts"] == 3  # each blocked attempt counts
    assert rec["last_error"] == "rate_limited"
    ch = r.json()["channels"]["slack"]
    assert ch["status"] == "retrying"
    assert ch["reason"] == "rate_limited"

    # generous bucket: sends go through
    mod.RATE_LIMITS["slack"] = 1000.0
    r2 = client.post("/v1/notify", json=_body(base, "ratelimit-msg-2"))
    assert r2.status_code == 200
    assert r2.json()["channels"]["slack"]["status"] == "ok"
    assert state["hits"].get("/slack", 0) == 1


def test_channel_health_reflects_outcomes(prog_server, mod):
    base, state = prog_server
    state["always_fail"].add("/dead")
    client = TestClient(mod.app)

    ok_body = _body(base, "health-ok-1")
    r = client.post("/v1/notify", json=ok_body)
    assert r.json()["channels"]["slack"]["status"] == "ok"

    bad_body = _body(base, "health-bad-1")
    bad_body["channels"]["slack_url"] = f"{base}/dead"
    client.post("/v1/notify", json=bad_body)

    h = client.get("/v1/channels")
    assert h.status_code == 200
    slack = h.json()["slack"]
    assert slack["ok"] >= 1
    assert slack["fail"] >= 3  # 3 failed attempts on /dead
    assert slack["consecutive_fail"] >= 1
    assert slack["last_ok"] is not None
    assert slack["last_fail"] is not None
