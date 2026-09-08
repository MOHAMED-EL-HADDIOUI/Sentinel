"""Live outbound-delivery tests for notification-service (local http.server capture)."""
import hashlib
import hmac
import importlib.util
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest
from fastapi.testclient import TestClient

SERVICE_PATH = "services/notification-service/main.py"


def load_service():
    spec = importlib.util.spec_from_file_location("notify_main", SERVICE_PATH)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def capture_server():
    captured = {}  # path -> list of {"headers": dict, "body": bytes, "json": obj}

    class Handler(BaseHTTPRequestHandler):
        def _record(self):
            length = int(self.headers.get("Content-Length", 0) or 0)
            raw = self.rfile.read(length) if length else b""
            try:
                parsed = json.loads(raw.decode("utf-8")) if raw else None
            except Exception:
                parsed = None
            captured.setdefault(self.path, []).append(
                {"headers": dict(self.headers), "body": raw, "json": parsed}
            )
            return raw

        def do_POST(self):
            self._record()
            if self.path == "/fail":
                self.send_response(500)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(b'{"error":"boom"}')
                return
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
    yield f"http://127.0.0.1:{port}", captured
    srv.shutdown()
    thread.join(timeout=5)


def test_all_four_senders_deliver(capture_server):
    base, captured = capture_server
    mod = load_service()
    secret = "s3cr3t"

    mod.send_slack(f"{base}/slack", "hello slack", blocks=[{"type": "section"}])
    mod.send_teams(f"{base}/teams", "Title T", "body text", severity="critical")
    mod.send_pagerduty("RK123", "disk full", "critical", "api", api_url=f"{base}/pagerduty")
    mod.send_webhook(f"{base}/webhook", {"severity": "critical", "text": "hi"}, secret=secret)

    slack = captured["/slack"][-1]["json"]
    assert slack["text"] == "hello slack"
    assert slack["blocks"] == [{"type": "section"}]

    teams = captured["/teams"][-1]["json"]
    assert teams["@type"] == "MessageCard"
    assert teams["@context"] == "http://schema.org/extensions"
    assert teams["title"] == "Title T"
    assert teams["text"] == "body text"
    assert "themeColor" in teams  # severity-mapped

    pd = captured["/pagerduty"][-1]["json"]
    assert pd["routing_key"] == "RK123"
    assert pd["event_action"] == "trigger"
    assert pd["payload"]["summary"] == "disk full"
    assert pd["payload"]["severity"] == "critical"
    assert pd["payload"]["source"] == "api"

    wh = captured["/webhook"][-1]
    assert wh["json"] == {"severity": "critical", "text": "hi"}
    # HMAC check: header must equal HMAC-SHA256 hex of canonical JSON body
    headers_lc = {k.lower(): v for k, v in wh["headers"].items()}
    sig = headers_lc.get("x-signature-256")
    assert sig, "missing X-Signature-256 header"
    expected = hmac.new(
        secret.encode(),
        json.dumps({"severity": "critical", "text": "hi"}, separators=(",", ":"), sort_keys=True).encode(),
        hashlib.sha256,
    ).hexdigest()
    assert sig == expected


def test_one_channel_failure_does_not_break_others(capture_server):
    base, captured = capture_server
    mod = load_service()
    client = TestClient(mod.app)

    payload = {
        "severity": "critical",
        "team": "sre",
        "service": "api",
        "text": "boom",
        "channels": {
            "slack_url": f"{base}/fail",  # will 500 -> error, must not 500 the endpoint
            "teams_url": f"{base}/teams",
            "pagerduty_key": "RK123",
            "webhook_url": f"{base}/webhook",
            "webhook_secret": "s3cr3t",
        },
    }
    # Point pagerduty at the local server via test-only override key
    payload["channels"]["pagerduty_api_url"] = f"{base}/pagerduty"

    r = client.post("/v1/notify", json=payload)
    assert r.status_code == 200, r.text
    data = r.json()
    # legacy fields intact
    assert data["routed"] == "pagerduty+slack"
    assert data["severity"] == "critical"
    assert data["team"] == "sre"
    ch = data["channels"]
    assert ch["slack"]["status"] == "error"
    assert ch["teams"]["status"] == "ok"
    assert ch["pagerduty"]["status"] == "ok"
    assert ch["webhook"]["status"] == "ok"

    # unconfigured channels are skipped, endpoint still 200
    r2 = client.post("/v1/notify", json={"severity": "info", "text": "hi"})
    assert r2.status_code == 200
    ch2 = r2.json()["channels"]
    assert all(ch2[k]["status"] == "skipped" for k in ("slack", "teams", "pagerduty", "webhook"))
    assert r2.json()["routed"] == "slack"


def test_invalid_non_https_url_rejected():
    mod = load_service()
    with pytest.raises(ValueError):
        mod.send_slack("http://example.com/hook", "x")
    with pytest.raises(ValueError):
        mod.send_teams("http://example.com/hook", "t", "x")
    with pytest.raises(ValueError):
        mod.send_webhook("http://example.com/hook", {"a": 1})
    # also via endpoint: reported as per-channel error, not a 500
    client = TestClient(mod.app)
    r = client.post(
        "/v1/notify",
        json={"severity": "info", "text": "hi", "channels": {"slack_url": "http://example.com/hook"}},
    )
    assert r.status_code == 200
    assert r.json()["channels"]["slack"]["status"] == "error"
