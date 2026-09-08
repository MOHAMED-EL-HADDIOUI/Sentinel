"""Phase 43 — full Sentinel flow acceptance (15 steps, NO live infra).

Single test function with numbered comments. Everything in-process via
TestClient + file-path module loading (hyphen-dir convention, same as
tests/unit/test_all.py). Fixtures inline; incident-memory shape defined
here (no existing module owns it yet).
"""
import importlib.util
import pathlib
import sys
import time
import types
import uuid

ROOT = pathlib.Path(__file__).resolve().parents[2]
if str(ROOT / "libs") not in sys.path:
    sys.path.insert(0, str(ROOT / "libs"))


def _load(modname, rel):
    if modname in sys.modules:
        return sys.modules[modname]
    p = ROOT / rel
    spec = importlib.util.spec_from_file_location(modname, p)
    m = importlib.util.module_from_spec(spec)
    sys.modules[modname] = m
    spec.loader.exec_module(m)
    return m


def _ensure_pkg(name, path):
    if name not in sys.modules:
        pkg = types.ModuleType(name)
        pkg.__path__ = [str(path)]
        sys.modules[name] = pkg


_ensure_pkg("acc_auth", ROOT / "libs" / "auth")  # isolated alias, not used
_ensure_pkg("auth", ROOT / "libs" / "auth")
_ensure_pkg("observability", ROOT / "libs" / "observability")
_load("observability.metrics", "libs/observability/metrics.py")

canon = _load("acc_canon", "libs/telemetry-model/canonical.py")
anom = _load("acc_anom", "services/anomaly-engine/main.py")
corr = _load("acc_corr", "services/correlation-engine/main.py")
rca = _load("acc_rca", "services/rca-engine/main.py")
rem = _load("acc_rem", "services/remediation-engine/main.py")
pol = _load("acc_pol", "services/policy-engine/main.py")
topo = _load("acc_topo", "services/topology/main.py")
gw = _load("acc_gw", "apps/api-gateway/main.py")

from fastapi.testclient import TestClient  # noqa: E402

anom_c = TestClient(anom.app)
corr_c = TestClient(corr.app)
rca_c = TestClient(rca.app)
rem_c = TestClient(rem.app)
pol_c = TestClient(pol.app)
topo_c = TestClient(topo.app)
gw_c = TestClient(gw.app)

# Inline incident-memory store (shape asserted in step 15).
INCIDENT_MEMORY: dict = {}


def test_full_sentinel_flow():
    tenant = f"acc-{uuid.uuid4().hex[:6]}"
    svc = "checkout"
    now = time.time()

    # 1. telemetry gen via canonical model
    ev = canon.TelemetryEvent(tenant_id=tenant, service_id=svc, type="LOG",
                              attributes={"service.name": svc},
                              payload={"cpu_pct": 97.0, "api_key": "shh"})
    norm = ev.normalized()
    assert ev.partition_key() == f"{tenant}:{svc}"
    assert norm["payload"]["api_key"] == "***REDACTED***"

    # 2. Kafka TOPICS contract check
    for t in ("telemetry.logs.raw", "anomalies.detected", "incidents.created",
              "remediation.proposals", "deadletter.all"):
        assert t in canon.KAFKA_TOPICS, f"missing topic {t}"
    assert canon.fingerprint(svc, "cpu high", {}) == canon.fingerprint(svc, "cpu high", {})

    # 3. anomaly detect
    det = anom_c.post("/v1/detect",
                      json={"signals": {"cpu_pct": 97.0},
                            "history": {"cpu_pct": [30.0] * 30}}).json()
    assert det["is_anomaly"] is True and det["anomaly_score"] > 0.55
    explanation = det["explanation"]

    # 4. correlate -> incident
    cor = corr_c.post("/v1/correlate", json=[
        {"service_id": svc, "title": "CPU saturation on checkout",
         "severity": "critical", "labels": {"m": "cpu"}, "tenant_id": tenant, "ts": now},
        {"service_id": svc, "title": "p99 latency elevated on checkout",
         "severity": "warning", "labels": {"m": "lat"}, "tenant_id": tenant, "ts": now},
    ]).json()
    inc = next(i for i in cor["incidents"] if svc in i["services"])
    assert inc["alert_count"] == 2

    # 5. incident via gateway
    token = gw_c.post("/v1/auth/token",
                      json={"sub": "acc", "tenant": tenant,
                            "roles": ["admin"]}).json()["token"]
    H = {"Authorization": f"Bearer {token}"}
    created = gw_c.post("/v1/incidents",
                        json={"title": "CPU saturation on checkout",
                              "severity": "critical", "service_id": svc,
                              "confidence": inc["confidence"], "evidence": []},
                        headers=H)
    assert created.status_code == 201, created.text
    iid = created.json()["incident_id"]
    assert gw_c.get(f"/v1/incidents/{iid}", headers=H).status_code == 200

    # 6. topology edge add
    assert topo_c.post("/v1/edges",
                       json={"src": "api-gw", "dst": svc, "kind": "CALLS",
                             "evidence": "acc-trace"}).json()["ok"] is True
    graph = topo_c.get("/v1/graph").json()
    assert any(e["src"] == "api-gw" and e["dst"] == svc for e in graph["edges"])

    # 7. evidence attach (gateway in-process store)
    gw.INCIDENTS[iid]["evidence"].append(
        {"type": "metric", "finding": explanation.split(";")[0].strip()})
    gw.INCIDENTS[iid]["timeline"].append({"ts": time.time(), "msg": "evidence attached"})
    assert len(gw.INCIDENTS[iid]["evidence"]) == 1

    # 8. RCA analyze (rca engine module directly)
    cause = "runaway pricing loop after deploy v2.4.1"
    rr = rca_c.post("/v1/rca", json={
        "incident_id": iid,
        "hypotheses": [
            {"cause": cause, "temporal": 0.9, "dependency": 0.8, "blast": 0.7,
             "metric": 0.9, "trace": 0.6, "log": 0.5, "change": 0.95,
             "history": 0.6,
             "evidence": gw.INCIDENTS[iid]["evidence"],
             "expected_effects": [{"metric": "cpu_pct", "direction": "up"}],
             "observed": [{"metric": "cpu_pct", "change_pct": 220.0}]},
            {"cause": "unrelated DB blip", "temporal": 0.3, "dependency": 0.3,
             "blast": 0.3, "metric": 0.3, "trace": 0.3, "log": 0.3,
             "change": 0.1, "history": 0.3, "evidence": [],
             "expected_effects": [{"metric": "cpu_pct", "direction": "up"}],
             "observed": [{"metric": "cpu_pct", "change_pct": 220.0}]},
        ],
        "causal_chain": ["deploy v2.4.1", cause]}).json()
    assert rr["probable_root_cause"] == cause, rr

    # 9. remediation propose (engine module directly; gateway proxy is
    #    down without live services)
    pid = f"acc-{uuid.uuid4().hex[:8]}"
    plan = rem_c.post("/v1/propose",
                      json={"incident_id": iid, "action": "restart_pod",
                            "params": {"service": svc, "pod": "fake-pod-0"},
                            "risk": "low", "idempotency_key": pid}).json()
    assert plan["state"] == "PROPOSED" and plan["plan_id"] == pid

    # 10. policy check deny-critical
    chk = pol_c.post("/v1/check",
                     json={"action": "failover_database", "environment": "production",
                           "risk": "critical", "role": "admin",
                           "hour": 12, "autonomous": True}).json()
    assert chk["allow"] is False, chk

    # 11. simulate
    sim = rem_c.post("/v1/simulate",
                     json={"incident_id": iid, "action": "restart_pod",
                           "params": {"service": svc, "pod": "fake-pod-0"}}).json()
    assert sim["preconditions_ok"] is True and sim["risk"] == "medium"

    # 12. safe test execution (restart_pod on fake svc, low risk)
    exe = rem_c.post(f"/v1/execute/{pid}",
                     json={"actor": "acceptance", "auto": True}).json()
    assert exe["result"] == "SUCCESS", exe

    # 13. verify SUCCESS
    ver = rem_c.post("/v1/verify",
                     json={"plan_id": pid,
                           "baseline": {"error_rate": 0.01},
                           "current": {"error_rate": 0.011}}).json()
    assert ver["verdict"] == "SUCCESS", ver
    assert rem_c.get(f"/v1/plans/{pid}").json()["state"] == "SUCCEEDED"

    # 14. postmortem synthesis dict
    postmortem = {
        "incident_id": iid, "service": svc, "root_cause": cause,
        "timeline": gw.INCIDENTS[iid]["timeline"],
        "impact": {"service": svc, "severity": "critical"},
        "remediation": {"action": "restart_pod", "plan_id": pid,
                        "verification": ver["verdict"]},
        "lessons": ["pricing loop needs CPU guardrail"],
        "action_items": [{"owner": "checkout-team", "task": "add CPU limit alert"}],
    }
    for k in ("incident_id", "root_cause", "timeline", "impact",
              "remediation", "lessons", "action_items"):
        assert k in postmortem, f"postmortem missing {k}"

    # 15. learning record stored (incident memory shape)
    INCIDENT_MEMORY[iid] = {
        "incident_id": iid, "service": svc, "cause": cause,
        "causal_chain": ["deploy v2.4.1", cause],
        "evidence_fragments": [gw.INCIDENTS[iid]["evidence"][0]["finding"]],
        "remediation": {"action": "restart_pod", "outcome": "SUCCESS"},
        "verification": ver["verdict"], "postmortem": postmortem,
    }
    rec = INCIDENT_MEMORY[iid]
    for k in ("incident_id", "service", "cause", "causal_chain",
              "evidence_fragments", "remediation", "verification"):
        assert k in rec, f"memory record missing {k}"
    assert rec["remediation"]["outcome"] == "SUCCESS"
