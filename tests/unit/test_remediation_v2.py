"""Phase 23-24: remediation safety v2 (formal state machine) + blast-radius engine."""
import importlib.util
import pathlib
import sys
import time

from fastapi.testclient import TestClient


def load():
    p = pathlib.Path(__file__).resolve().parents[2] / "services/remediation-engine/main.py"
    name = "rem_v2_test_mod"
    if name in sys.modules:
        del sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, p)
    m = importlib.util.module_from_spec(spec)
    sys.modules[name] = m
    spec.loader.exec_module(m)
    # reset module-global thresholds in case a prior run mutated them
    m.THRESHOLDS.update({"max_affected_services": 2, "max_affected_percent": 10,
                         "production_auto_execute": False})
    return m


rem = load()
c = TestClient(rem.app)


def propose(action="restart_pod", risk="medium", key=None):
    body = {"incident_id": "INC-V2", "action": action, "risk": risk}
    if key:
        body["idempotency_key"] = key
    r = c.post("/v1/propose", json=body)
    assert r.status_code == 200, r.text
    return r.json()


def trans(pid, to_state, actor="tester", **kw):
    r = c.post(f"/v1/plans/{pid}/transition", json={"to_state": to_state, "actor": actor, **kw})
    return r


def walk(pid, actor="tester", approval=None):
    for s in ("SIMULATED", "POLICY_CHECKED", "PENDING_APPROVAL"):
        r = trans(pid, s, actor)
        assert r.status_code == 200, (s, r.text)
    kw = {"approval": approval} if approval else {}
    r = trans(pid, "APPROVED", actor, **kw)
    assert r.status_code == 200, r.text
    return r.json()


def test_happy_path_proposed_to_succeeded():
    p = propose()
    assert p["state"] == "PROPOSED"
    assert p["history"][0]["state"] == "PROPOSED"
    walk(p["plan_id"], approval={"by": "alice", "at": time.time()})
    r = trans(p["plan_id"], "EXECUTING")
    assert r.status_code == 200, r.text
    r = trans(p["plan_id"], "VERIFYING")
    assert r.status_code == 200, r.text
    v = c.post("/v1/verify", json={"baseline": {"err": 0.01}, "current": {"err": 0.011},
                                   "plan_id": p["plan_id"]})
    assert v.status_code == 200 and v.json()["verdict"] == "SUCCESS"
    full = c.get(f"/v1/plans/{p['plan_id']}").json()
    assert full["state"] == "SUCCEEDED"
    states = [h["state"] for h in full["history"]]
    for s in ("PROPOSED", "SIMULATED", "POLICY_CHECKED", "PENDING_APPROVAL",
              "APPROVED", "EXECUTING", "VERIFYING", "SUCCEEDED"):
        assert s in states, states
    assert full["approval"]["by"] == "alice"
    assert full["verification"]["verdict"] == "SUCCESS"


def test_skip_step_rejected():
    p = propose()
    r = trans(p["plan_id"], "EXECUTING")
    assert r.status_code == 422, r.text
    detail = r.json()["detail"]
    assert detail["got"] == "EXECUTING"
    assert detail["expected"] == ["SIMULATED"]
    # state unchanged
    assert c.get(f"/v1/plans/{p['plan_id']}").json()["state"] == "PROPOSED"


def test_approval_gate_on_high():
    p = propose(action="rollback_deployment", risk="high")
    denied = c.post(f"/v1/execute/{p['plan_id']}", json={})
    assert denied.status_code == 403, denied.text
    ok = c.post(f"/v1/execute/{p['plan_id']}",
                json={"human_approval": {"by": "bob", "at": time.time()}})
    assert ok.status_code == 200, ok.text
    body = ok.json()
    assert body["state"] == "VERIFYING"
    assert body["approval"]["by"] == "bob"
    # legacy compat fields preserved
    assert body["status"] == "executed" and body["result"] == "SUCCESS"


def test_rollback_from_failed():
    p = propose(action="scale_deployment")
    walk(p["plan_id"])
    r = trans(p["plan_id"], "EXECUTING")
    assert r.status_code == 200, r.text
    r = trans(p["plan_id"], "VERIFYING")
    assert r.status_code == 200, r.text
    v = c.post("/v1/verify", json={"baseline": {"err": 0.01}, "current": {"err": 0.9},
                                   "plan_id": p["plan_id"]})
    assert v.json()["verdict"] == "REGRESSION"
    assert c.get(f"/v1/plans/{p['plan_id']}").json()["state"] == "FAILED"
    rb = c.post(f"/v1/plans/{p['plan_id']}/rollback", json={"actor": "oncall"})
    assert rb.status_code == 200, rb.text
    body = rb.json()
    assert body["state"] == "ROLLED_BACK"
    assert body["rollback_of"]["from_state"] == "FAILED"
    # terminal: further transitions rejected
    r2 = trans(p["plan_id"], "EXECUTING")
    assert r2.status_code == 422


def test_rollback_unavailable_action_rejected():
    p = propose(action="restart_pod")  # rollback == "n/a"
    walk(p["plan_id"])
    r = trans(p["plan_id"], "FAILED")  # PENDING_APPROVAL -> FAILED (denied)
    # walk() leaves plan APPROVED; drive to FAILED via fresh plan instead
    assert r.status_code == 422  # APPROVED -> FAILED is illegal
    p2 = propose(action="restart_pod")
    for s in ("SIMULATED", "POLICY_CHECKED", "PENDING_APPROVAL"):
        assert trans(p2["plan_id"], s).status_code == 200
    assert trans(p2["plan_id"], "FAILED").status_code == 200  # denied at approval
    rb = c.post(f"/v1/plans/{p2['plan_id']}/rollback", json={"actor": "oncall"})
    assert rb.status_code == 422, rb.text


def test_blast_blocks_oversized_action():
    big = c.post("/v1/blast-radius", json={"action": "restart_pod",
                                           "services": ["a", "b", "c", "d"],
                                           "traffic_rps": 100, "slo_impact_pct": 5,
                                           "tenants": ["t1"]}).json()
    assert big["affected_services"] == 4
    assert big["allowed"] is False and big["reasons"]
    assert big["requires_approval"] is True
    pct = c.post("/v1/blast-radius", json={"action": "restart_pod",
                                           "services": ["a"],
                                           "traffic_rps": 100, "slo_impact_pct": 50,
                                           "tenants": ["t1"]}).json()
    assert pct["allowed"] is False and pct["reasons"]
    small = c.post("/v1/blast-radius", json={"action": "restart_pod",
                                             "services": ["a"],
                                             "traffic_rps": 100, "slo_impact_pct": 5,
                                             "tenants": ["t1"]}).json()
    assert small["allowed"] is True and small["reasons"] == []
    prod_auto = c.post("/v1/blast-radius", json={"action": "failover_database",
                                                 "services": ["db"],
                                                 "traffic_rps": 10, "slo_impact_pct": 1,
                                                 "tenants": ["t1"],
                                                 "env": "production", "auto": True}).json()
    assert prod_auto["allowed"] is False


def test_execute_honors_blast_check():
    p = propose()
    bad_blast = {"action": "restart_pod", "services": ["a", "b", "c"],
                 "traffic_rps": 10, "slo_impact_pct": 1, "tenants": ["t1"]}
    r = c.post(f"/v1/execute/{p['plan_id']}", json={"blast": bad_blast})
    assert r.status_code == 403, r.text
    # plan state untouched by blocked execute
    assert c.get(f"/v1/plans/{p['plan_id']}").json()["state"] == "PROPOSED"


def test_thresholds_updatable():
    before = c.get("/v1/blast-radius/thresholds").json()
    assert before["max_affected_services"] == 2
    upd = c.put("/v1/blast-radius/thresholds",
                json={"max_affected_services": 10, "max_affected_percent": 50}).json()
    assert upd["max_affected_services"] == 10 and upd["max_affected_percent"] == 50
    now_ok = c.post("/v1/blast-radius", json={"action": "restart_pod",
                                              "services": ["a", "b", "c", "d"],
                                              "traffic_rps": 100, "slo_impact_pct": 5,
                                              "tenants": ["t1"]}).json()
    assert now_ok["allowed"] is True
    # restore defaults so other tests are unaffected
    c.put("/v1/blast-radius/thresholds",
          json={"max_affected_services": 2, "max_affected_percent": 10,
                "production_auto_execute": False})


def test_legacy_routes_preserved():
    p = c.post("/v1/propose", json={"incident_id": "INC-1", "action": "rollback_deployment",
                                    "idempotency_key": "legacy-k"}).json()
    again = c.post("/v1/propose", json={"incident_id": "INC-1", "action": "rollback_deployment",
                                        "idempotency_key": "legacy-k"}).json()
    assert p["plan_id"] == again["plan_id"]
    s = c.post("/v1/simulate", json={"incident_id": "INC-1",
                                     "action": "rollback_deployment"}).json()
    assert s["requires_approval"] is True and s["preconditions_ok"] is True
    v = c.post("/v1/verify", json={"baseline": {"err": 0.01},
                                   "current": {"err": 0.011}}).json()
    assert v["verdict"] == "SUCCESS"
    assert c.get("/healthz").json() == {"ok": True}
