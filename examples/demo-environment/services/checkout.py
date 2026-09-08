"""Demo checkout leaf service (Phase 41).

Stdlib only (http.server). Endpoints:
  GET /healthz   -> {"ok": true, "service": "checkout"}
  GET|POST /checkout -> sleeps LATENCY_MS, then fails with HTTP 500 at
      ERROR_RATE probability; otherwise 200 with this service's counters.
  GET /metrics   -> {"total": N, "ok": N, "errors": N}

Knobs via env: PORT (default 9103), LATENCY_MS (default 50),
ERROR_RATE (default 0.0). DOWNSTREAM_URL is accepted for uniform
configuration but ignored here (checkout is the leaf of
frontend -> api -> checkout).
"""

import json
import os
import random
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

SERVICE_NAME = os.environ.get("SERVICE_NAME", "checkout")
PORT = int(os.environ.get("PORT", "9103"))
DOWNSTREAM_URL = os.environ.get("DOWNSTREAM_URL", "").rstrip("/")

TOTAL = 0
OK = 0
ERRORS = 0


def knobs():
    try:
        latency = max(0, int(os.environ.get("LATENCY_MS", "50")))
    except ValueError:
        latency = 50
    try:
        rate = min(1.0, max(0.0, float(os.environ.get("ERROR_RATE", "0.0"))))
    except ValueError:
        rate = 0.0
    return latency, rate


def counters():
    return {"total": TOTAL, "ok": OK, "errors": ERRORS}


def send(handler, status, payload):
    body = json.dumps(payload).encode("utf-8")
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json")
    handler.send_header("Content-Length", str(len(body)))
    handler.end_headers()
    handler.wfile.write(body)


def serve_checkout():
    global TOTAL, OK, ERRORS
    TOTAL += 1
    latency_ms, error_rate = knobs()
    time.sleep(min(latency_ms, 30000) / 1000.0)
    if random.random() < error_rate:
        ERRORS += 1
        return 500, {"ok": False, "service": SERVICE_NAME,
                     "error": "injected fault (ERROR_RATE=%.2f)" % error_rate,
                     "latency_ms": latency_ms, "counters": counters()}
    downstream = None
    if DOWNSTREAM_URL:
        try:
            with urllib.request.urlopen(DOWNSTREAM_URL + "/checkout",
                                        timeout=15) as resp:
                downstream = {"status": resp.status,
                              "body": json.loads(resp.read().decode("utf-8"))}
        except Exception as exc:  # noqa: BLE001 - surface, don't crash
            downstream = {"status": 0, "error": str(exc)[:200]}
    OK += 1
    return 200, {"ok": True, "service": SERVICE_NAME,
                 "latency_ms": latency_ms, "downstream": downstream,
                 "counters": counters()}


class Handler(BaseHTTPRequestHandler):
    server_version = "demo-checkout/41"

    def log_message(self, fmt, *args):  # keep demo logs quiet
        pass

    def _route(self):
        if self.path == "/healthz":
            send(self, 200, {"ok": True, "service": SERVICE_NAME})
        elif self.path == "/metrics":
            send(self, 200, {"service": SERVICE_NAME, **counters()})
        elif self.path == "/checkout":
            status, payload = serve_checkout()
            send(self, status, payload)
        else:
            send(self, 404, {"ok": False, "error": "not found"})

    def do_GET(self):
        self._route()

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            self.rfile.read(length)
        self._route()


if __name__ == "__main__":
    print("%s listening on :%d (downstream=%s)"
          % (SERVICE_NAME, PORT, DOWNSTREAM_URL or "none"), flush=True)
    ThreadingHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
