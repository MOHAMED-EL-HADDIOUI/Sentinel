import importlib.util, pathlib, sys
def load(rel, name):
    p = pathlib.Path(__file__).resolve().parents[2] / rel
    spec = importlib.util.spec_from_file_location(name, p)
    m = importlib.util.module_from_spec(spec); sys.modules[name] = m; spec.loader.exec_module(m); return m
canon = load("libs/telemetry-model/canonical.py", "canon")
feat = load("workers/feature-workers/worker.py", "feat")
ev = load("ml/evaluation/eval.py", "evm")
slo = load("services/slo/engine.py", "slo")
TelemetryEvent, fingerprint, redact = canon.TelemetryEvent, canon.fingerprint, canon.redact
percentile, features = feat.percentile, feat.features
evaluate = ev.evaluate
burn_rate = slo.burn_rate
def test_redact():
    assert redact({"api_key": "x", "ok": 1})["api_key"] == "***REDACTED***"
def test_partition():
    e = TelemetryEvent(tenant_id="t", service_id="s", trace={"trace_id": "abc"})
    assert e.partition_key("trace") == "abc"
def test_fp():
    assert fingerprint("s", "t", {}) == fingerprint("s", "t", {})
def test_pct():
    assert percentile([1, 2, 3, 4], 50) == 2.5
def test_eval():
    assert evaluate([{"pred": 1, "truth": 1, "grounded": True}])["top1"] == 1.0
def test_burn():
    assert burn_rate(0.002) == 2.0
def test_multi_score():
    anom = load("services/anomaly-engine/main.py", "anom")
    assert abs(anom.zscore(10, [1, 2, 3])) > 1
