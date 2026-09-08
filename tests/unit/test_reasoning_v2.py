"""Reasoning v2: topology hardening, causal v2, counterfactual."""
import importlib.util, sys, pathlib, time
def load(rel, name):
    p = pathlib.Path(__file__).resolve().parents[2] / rel
    spec = importlib.util.spec_from_file_location(name, p)
    m = importlib.util.module_from_spec(spec); sys.modules[name] = m; spec.loader.exec_module(m); return m
from fastapi.testclient import TestClient
topo = load("services/topology/main.py", "topo_v2"); ct = TestClient(topo.app)
rca = load("services/rca-engine/main.py", "rca_v2"); cr = TestClient(rca.app)
def _clear_topo():
    topo.G.clear()
def test_edge_confidence_grows_with_repeated_trace():
    _clear_topo()
    ct.post("/v1/edges", json={"src": "t2-a", "dst": "t2-b", "kind": "CALLS", "evidence": "trace"})
    c1 = ct.get("/v1/graph").json()["edges"][0]["confidence"]
    ct.post("/v1/edges", json={"src": "t2-a", "dst": "t2-b", "kind": "CALLS", "evidence": "trace"})
    g = ct.get("/v1/graph").json()
    e = [x for x in g["edges"] if x["src"] == "t2-a"][0]
    assert e["evidence_count"] == 2
    assert e["confidence"] > c1
    assert "trace" in e["source_types"]
def test_conflicting_kind_keeps_higher_confidence_and_records_conflict():
    _clear_topo()
    ct.post("/v1/edges", json={"src": "t2-c", "dst": "t2-d", "kind": "CALLS", "confidence": 0.8})
    ct.post("/v1/edges", json={"src": "t2-c", "dst": "t2-d", "kind": "PUBSUB", "confidence": 0.3})
    e = [x for x in ct.get("/v1/graph").json()["edges"] if x["src"] == "t2-c"][0]
    assert e["kind"] == "CALLS"
    assert len(e.get("conflicts", [])) >= 1
def test_batch_dedups():
    _clear_topo()
    r = ct.post("/v1/edges/batch", json={"edges": [
        {"src": "t2-e", "dst": "t2-f", "kind": "CALLS"},
        {"src": "t2-e", "dst": "t2-f", "kind": "CALLS"}]}).json()
    assert r["ok"] is True
    e = [x for x in ct.get("/v1/graph").json()["edges"] if x["src"] == "t2-e"][0]
    assert e["evidence_count"] == 1
def test_decay_lowers_read_time_confidence():
    _clear_topo()
    ct.post("/v1/edges", json={"src": "t2-g", "dst": "t2-h", "kind": "CALLS"})
    # age the edge 10h
    topo.G["t2-g"]["t2-h"]["last_seen"] = time.time() - 10 * 3600
    raw = [x for x in ct.get("/v1/graph").json()["edges"] if x["src"] == "t2-g"][0]["confidence"]
    dec = [x for x in ct.get("/v1/graph?decay_hours=1").json()["edges"] if x["src"] == "t2-g"][0]["confidence"]
    assert dec < raw
    # no mutation: raw unchanged
    raw2 = [x for x in ct.get("/v1/graph").json()["edges"] if x["src"] == "t2-g"][0]["confidence"]
    assert raw2 == raw
def test_prune_removes_stale():
    _clear_topo()
    ct.post("/v1/edges", json={"src": "t2-i", "dst": "t2-j", "kind": "CALLS"})
    topo.G["t2-i"]["t2-j"]["last_seen"] = time.time() - 50 * 3600
    r = ct.delete("/v1/graph/prune?older_than_hours=24").json()
    assert r["pruned"] >= 1
    assert all(not (x["src"] == "t2-i") for x in ct.get("/v1/graph").json()["edges"])
def test_counterfactual_supported():
    r = cr.post("/v1/counterfactual", json={"cause": "db",
        "expected_effects": [{"metric": "p99", "direction": "up"}, {"metric": "err", "direction": "up"}],
        "observed": [{"metric": "p99", "change_pct": 80}, {"metric": "err", "change_pct": 50}]}).json()
    assert r["verdict"] == "supported" and r["consistency"] == 1.0
def test_counterfactual_contradicted():
    r = cr.post("/v1/counterfactual", json={"cause": "db",
        "expected_effects": [{"metric": "p99", "direction": "up"}, {"metric": "err", "direction": "up"}],
        "observed": [{"metric": "p99", "change_pct": -10}, {"metric": "err", "change_pct": -5}]}).json()
    assert r["verdict"] == "contradicted" and r["consistency"] == 0.0
def test_counterfactual_inconclusive():
    r = cr.post("/v1/counterfactual", json={"cause": "db",
        "expected_effects": [{"metric": "p99", "direction": "up"}, {"metric": "err", "direction": "up"}],
        "observed": [{"metric": "p99", "change_pct": 80}, {"metric": "err", "change_pct": -5}]}).json()
    assert r["verdict"] == "inconclusive"
def test_ambiguous_flag_when_close_scores():
    out = cr.post("/v1/rca", json={"incident_id": "INC-A", "hypotheses": [
        {"cause": "svc-a", "temporal": 1, "dependency": 1, "blast": 1, "metric": 1, "trace": 1, "log": 1, "change": 1, "history": 1, "evidence": [{"type": "m"}, {"type": "m2"}]},
        {"cause": "svc-b", "temporal": 1, "dependency": 1, "blast": 1, "metric": 1, "trace": 1, "log": 1, "change": 1, "history": 1, "evidence": [{"type": "m"}, {"type": "m2"}]}]}).json()
    assert out["ambiguous"] is True
    assert len(out["alternative_hypotheses"]) >= 1
def test_missing_evidence_listed():
    out = cr.post("/v1/rca", json={"incident_id": "INC-M", "hypotheses": [
        {"cause": "svc-x", "temporal": 1, "dependency": 1, "blast": 1, "metric": 1, "trace": 1, "log": 1, "change": 1, "history": 1,
         "evidence": [{"type": "m"}, {"type": "m2"}],
         "expected_effects": [{"metric": "p99", "direction": "up"}, {"metric": "cpu", "direction": "up"}],
         "observed": [{"metric": "p99", "change_pct": 50}]}]}).json()
    hyps = out.get("hypotheses") or [out]
    top = hyps[0] if "cause" in hyps[0] else out
    assert "cpu" in top.get("missing_evidence", [])
def test_rca_happy_path_preserved():
    cr.post("/v1/causal/edge", json={"src": "deploy", "dst": "cpu", "confidence": 0.9})
    out = cr.post("/v1/rca", json={"incident_id": "INC-9", "causal_chain": ["deploy", "cpu", "5xx"],
        "hypotheses": [{"cause": "checkout-v2", "temporal": 1, "dependency": 1, "blast": 1, "metric": 1, "trace": 1, "log": 1, "change": 1, "history": 1, "evidence": [{"type": "deployment"}]}]}).json()
    assert out["probable_root_cause"] == "checkout-v2" and out["confidence"] > 0.9
    unk = cr.post("/v1/rca", json={"incident_id": "INC-0", "hypotheses": []}).json()
    assert unk["probable_root_cause"] == "unknown" and unk["confidence"] == 0.0
def test_blast_radius_and_healthz():
    _clear_topo()
    ct.post("/v1/edges", json={"src": "frontend", "dst": "api", "rps": 100})
    b = ct.get("/v1/blast-radius/api").json()
    assert "frontend" in b["upstream"]
    assert ct.get("/healthz").json()["ok"] is True
    assert cr.get("/healthz").json()["ok"] is True
