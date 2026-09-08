"""One-command incident demo driver (Phase 42).

Drives the FULL scenario against RUNNING services -- pure httpx, no direct
service imports (containers serve on localhost ports in this env):

  1. generate synthetic metric histories
  2. POST <anomaly :8081>/v1/detect          (anomaly score)
  3. POST <correlation :8082>/v1/correlate   (alerts -> incident candidate)
  4. auth  <gateway :8080>/v1/auth/token, then POST /v1/incidents
  5. POST <topology :8083>/v1/edges          (frontend->api->checkout)
  6. POST <gateway>/v1/rca/analyze           (proxied to rca-engine)
  7. POST <gateway>/v1/remediations/propose + /v1/remediations/simulate
  8. print incident URL http://<web>:3000/incidents/{id}

Every step prints its status. Any connection failure prints a clear
message naming the missing service and exits non-zero -- success is
never faked. Exit 0 only if the incident URL was obtained.

Env overrides: GATEWAY_URL (default http://localhost:8080),
ANOMALY_URL (default http://localhost:8081),
CORRELATION_URL (default http://localhost:8082),
TOPOLOGY_URL (default http://localhost:8083),
WEB_URL (default http://localhost:3000), TENANT (default "default").
"""

from __future__ import annotations

import json
import os
import sys
import time
import uuid

import httpx

GATEWAY_URL = os.environ.get("GATEWAY_URL", "http://localhost:8080").rstrip("/")
ANOMALY_URL = os.environ.get("ANOMALY_URL", "http://localhost:8081").rstrip("/")
CORRELATION_URL = os.environ.get("CORRELATION_URL",
                                 "http://localhost:8082").rstrip("/")
TOPOLOGY_URL = os.environ.get("TOPOLOGY_URL",
                              "http://localhost:8083").rstrip("/")
WEB_URL = os.environ.get("WEB_URL", "http://localhost:3000").rstrip("/")
TENANT = os.environ.get("TENANT", "default")

SERVICE_NAMES = {
    ANOMALY_URL: "anomaly-engine (:8081)",
    CORRELATION_URL: "correlation-engine (:8082)",
    TOPOLOGY_URL: "topology (:8083)",
    GATEWAY_URL: "api-gateway (:8080)",
}


def step(n, msg):
    print("[%d/8] %s" % (n, msg), flush=True)


def fail(service_url, exc):
    name = SERVICE_NAMES.get(service_url, service_url)
    print("ERROR: cannot reach %s at %s: %s" % (name, service_url, exc),
          file=sys.stderr)
    print("HINT: start the stack first, e.g. `make demo` "
          "(docker compose up), then retry.", file=sys.stderr)
    raise SystemExit(1)


def post(url, payload, headers=None, timeout=30.0):
    try:
        resp = httpx.post(url, json=payload, headers=headers,
                          timeout=timeout)
    except httpx.ConnectError as exc:
        base = url.rsplit("/v1/", 1)[0]
        fail(base, exc)
    except httpx.HTTPError as exc:
        print("ERROR: HTTP transport failure for %s: %s" % (url, exc),
              file=sys.stderr)
        raise SystemExit(1)
    if resp.status_code >= 400:
        print("ERROR: %s returned %d: %s"
              % (url, resp.status_code, resp.text[:500]), file=sys.stderr)
        raise SystemExit(1)
    try:
        return resp.json()
    except ValueError:
        print("ERROR: %s returned non-JSON: %r" % (url, resp.text[:200]),
              file=sys.stderr)
        raise SystemExit(1)


def main() -> int:
    print("Sentinel demo incident driver (tenant=%r)" % TENANT, flush=True)

    # -- 1. synthetic metric histories: healthy baseline + spiking current --
    step(1, "generating synthetic metric histories (checkout latency/errors)")
    baseline_lat = [95.0 + (i % 7) for i in range(30)]
    baseline_err = [0.002 * (1 + (i % 5)) for i in range(30)]
    signals = {"checkout_latency_ms": 1850.0, "checkout_error_rate": 0.42}
    history = {"checkout_latency_ms": baseline_lat,
               "checkout_error_rate": baseline_err}
    print("      signals=%s" % json.dumps(signals))

    # -- 2. anomaly detect --
    step(2, "POST %s/v1/detect" % ANOMALY_URL)
    det = post(ANOMALY_URL + "/v1/detect",
               {"signals": signals, "history": history,
                "change_event_score": 0.8, "tenant_id": TENANT})
    score = float(det.get("anomaly_score", 0.0))
    print("      anomaly_score=%.3f is_anomaly=%s (%s)"
          % (score, det.get("is_anomaly"), det.get("explanation", "")[:120]))
    if not det.get("is_anomaly"):
        print("ERROR: synthetic spike was NOT flagged anomalous "
              "(score=%.3f); refusing to fake the demo." % score,
              file=sys.stderr)
        raise SystemExit(1)

    # -- 3. correlate alerts --
    step(3, "POST %s/v1/correlate" % CORRELATION_URL)
    now = time.time()
    alerts = [
        {"tenant_id": TENANT, "service_id": "checkout",
         "title": "checkout p99 latency 18x baseline", "severity": "critical",
         "labels": {"signal": "checkout_latency_ms"}, "ts": now},
        {"tenant_id": TENANT, "service_id": "checkout",
         "title": "checkout error-rate 42% (SLO burn)", "severity": "critical",
         "labels": {"signal": "checkout_error_rate"}, "ts": now},
        {"tenant_id": TENANT, "service_id": "api",
         "title": "deploy checkout v2.14.1 started", "severity": "warning",
         "labels": {"deploy": "checkout-v2.14.1"}, "ts": now - 300},
    ]
    corr = post(CORRELATION_URL + "/v1/correlate", alerts)
    incs = corr.get("incidents", [])
    print("      groups=%s incident_candidates=%d" % (corr.get("groups"), len(incs)))
    corr_conf = float(incs[0].get("confidence", 0.5)) if incs else 0.5

    # -- 4. gateway auth + create incident --
    step(4, "auth + POST %s/v1/incidents" % GATEWAY_URL)
    tok = post(GATEWAY_URL + "/v1/auth/token",
               {"sub": "demo-operator", "tenant": TENANT,
                "roles": ["admin"]})
    token = tok.get("token", "")
    if not token:
        print("ERROR: gateway issued no token.", file=sys.stderr)
        raise SystemExit(1)
    auth = {"Authorization": "Bearer " + token}
    print("      token acquired (sub=demo-operator)")
    incident = post(GATEWAY_URL + "/v1/incidents",
                    {"title": "checkout latency + errors after v2.14.1 deploy",
                     "severity": "critical", "service_id": "checkout",
                     "confidence": max(score, corr_conf),
                     "evidence": [
                         {"anomaly": det},
                         {"correlation": corr},
                     ]},
                    headers=auth)
    iid = incident.get("incident_id", "")
    if not iid:
        print("ERROR: gateway returned no incident_id: %r" % (incident,),
              file=sys.stderr)
        raise SystemExit(1)
    print("      incident created: %s" % iid)

    # -- 5. topology edges (direct, gateway exposes graph read-only) --
    step(5, "POST %s/v1/edges (frontend->api->checkout)" % TOPOLOGY_URL)
    for src, dst in (("frontend", "api"), ("api", "checkout")):
        post(TOPOLOGY_URL + "/v1/edges",
             {"src": src, "dst": dst, "kind": "CALLS",
              "rps": 120.0 if src == "frontend" else 115.0,
              "latency_ms": signals["checkout_latency_ms"] if dst == "checkout" else 210.0,
              "err": signals["checkout_error_rate"] if dst == "checkout" else 0.05,
              "evidence": "demo", "confidence": 0.9, "source": "manual"})
        print("      edge %s->%s ok" % (src, dst))

    # -- 6. RCA via gateway proxy --
    step(6, "POST %s/v1/rca/analyze" % GATEWAY_URL)
    rca = post(GATEWAY_URL + "/v1/rca/analyze",
               {"incident_id": iid,
                "timeline": [
                    {"ts": now - 300, "msg": "deploy checkout v2.14.1 started"},
                    {"ts": now - 120, "msg": "p99 latency 18x baseline"},
                    {"ts": now, "msg": "error-rate 42%%, incident %s opened" % iid},
                ],
                "causal_chain": ["deploy checkout v2.14.1", "checkout saturation"],
                "impact": {"service": "checkout", "error_rate": 0.42},
                "hypotheses": [
                    {"cause": "bad deploy checkout v2.14.1 saturating checkout",
                     "temporal": 0.9, "dependency": 0.9, "blast": 0.8,
                     "metric": 0.9, "trace": 0.7, "log": 0.6, "change": 0.95,
                     "history": 0.5,
                     "evidence": [
                         {"msg": "latency spike follows deploy by ~3min"},
                         {"msg": "errors isolated to checkout service"},
                         {"msg": "anomaly_score=%.3f" % score},
                     ],
                     "expected_effects": [
                         {"metric": "checkout_latency_ms", "direction": "up"},
                         {"metric": "checkout_error_rate", "direction": "up"},
                     ],
                     "observed": [
                         {"metric": "checkout_latency_ms", "change_pct": 1800.0},
                         {"metric": "checkout_error_rate", "change_pct": 2000.0},
                     ]},
                    {"cause": "upstream api regression",
                     "temporal": 0.3, "dependency": 0.4, "blast": 0.3,
                     "metric": 0.3, "trace": 0.3, "log": 0.2, "change": 0.1,
                     "history": 0.2, "evidence": [],
                     "expected_effects": [],
                     "observed": []},
                ]},
               headers=auth)
    print("      root_cause=%r confidence=%s"
          % (rca.get("probable_root_cause"), rca.get("confidence")))

    # -- 7. remediation propose + simulate via gateway --
    step(7, "POST %s/v1/remediations/propose + /simulate" % GATEWAY_URL)
    proposal = post(GATEWAY_URL + "/v1/remediations/propose",
                    {"incident_id": iid, "action": "rollback_deployment",
                     "params": {"service": "checkout", "to_version": "v2.14.0"},
                     "risk": "high",
                     "idempotency_key": "demo-%s" % uuid.uuid4().hex[:8]},
                    headers=auth)
    pid = proposal.get("plan_id", "")
    print("      plan=%s state=%s" % (pid, proposal.get("state")))
    sim = post(GATEWAY_URL + "/v1/remediations/simulate",
               {"incident_id": iid, "action": "rollback_deployment",
                "params": {"service": "checkout", "to_version": "v2.14.0"}},
               headers=auth)
    print("      simulate: expected_effect=%r preconditions_ok=%s"
          % (sim.get("expected_effect"), sim.get("preconditions_ok")))

    # -- 8. incident URL --
    step(8, "done")
    url = "%s/incidents/%s" % (WEB_URL, iid)
    print("INCIDENT_URL=%s" % url)
    print("incident URL %s" % url)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
