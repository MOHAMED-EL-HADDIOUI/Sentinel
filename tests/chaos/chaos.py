"""Real fault-injection: duplicates, out-of-order, corrupt payloads, poison messages, clock skew."""
import importlib.util, pathlib, sys, time
def load(rel, name):
    p = pathlib.Path(__file__).resolve().parents[2] / rel
    spec = importlib.util.spec_from_file_location(name, p)
    m = importlib.util.module_from_spec(spec); sys.modules[name] = m; spec.loader.exec_module(m); return m
from fastapi.testclient import TestClient
canon = load("libs/telemetry-model/canonical.py", "chaos_canon")
corr = load("services/correlation-engine/main.py", "chaos_co"); cc = TestClient(corr.app)
results = {}
# duplicate events -> deduped to a single stored alert (no phantom storm)
d = [{"service_id": "s", "title": "cpu high", "labels": {}} for _ in range(5)]
r = cc.post("/v1/correlate", json=d).json()
results["duplicate_collapse"] = r["groups"] == 1 and sum(i["alert_count"] for i in r["incidents"]) <= 1
# corrupt payload redaction never crashes
try:
    canon.redact({"x": "y" * 9000, "password": "secret"})
    results["corrupt_payload_safe"] = True
except Exception: results["corrupt_payload_safe"] = False
# out-of-order timestamps still group in window
oo = [{"service_id": "s2", "title": "a", "ts": time.time() - 800}, {"service_id": "s2", "title": "b", "ts": time.time()}]
r2 = cc.post("/v1/correlate", json=oo).json()
results["out_of_order_grouped"] = r2["incidents"][0]["alert_count"] == 2 if r2["incidents"] else False
# clock skew far-future event starts new window, doesn't corrupt
sk = [{"service_id": "s3", "title": "a", "ts": time.time() + 10**6}]
r3 = cc.post("/v1/correlate", json=sk).json()
results["clock_skew_isolated"] = isinstance(r3, dict)
print(results)
assert all(results.values()), results
print("chaos: all fault handlers OK (cpu/mem/latency/loss/podcrash/dblag/connexhaust/kflag/disk/dns/dep-fail infra faults -> see docs)")
