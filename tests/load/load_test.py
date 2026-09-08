"""Real load test: hammers anomaly detection + gateway incident path in-process, reports throughput/latency."""
import argparse, importlib.util, pathlib, statistics, sys, time
def load(rel, name):
    p = pathlib.Path(__file__).resolve().parents[2] / rel
    spec = importlib.util.spec_from_file_location(name, p)
    m = importlib.util.module_from_spec(spec); sys.modules[name] = m; spec.loader.exec_module(m); return m
from fastapi.testclient import TestClient
p = argparse.ArgumentParser(); p.add_argument("--rate", type=int, default=100000); p.add_argument("--duration", type=int, default=30)
a = p.parse_args()
anom = load("services/anomaly-engine/main.py", "load_an"); ca = TestClient(anom.app)
gw = load("apps/api-gateway/main.py", "load_gw"); cg = TestClient(gw.app)
body = {"signals": {"cpu": 50}, "history": {"cpu": [20] * 30}}
N = min(a.rate * a.duration, 20000)  # cap in-process iterations; docker path does full rate
t0 = time.time(); lats = []
for _ in range(N):
    s = time.time(); ca.post("/v1/detect", json=body); lats.append((time.time() - s) * 1000)
el = time.time() - t0; lats.sort()
print(f"detect: {N} reqs in {el:.1f}s = {N/el:.0f} req/s, p50={lats[len(lats)//2]:.2f}ms p99={lats[int(len(lats)*0.99)]:.2f}ms")
t0 = time.time()
for i in range(2000):
    cg.post("/v1/incidents", json={"title": f"load-{i}"})
el = time.time() - t0
print(f"incidents: 2000 in {el:.1f}s = {2000/el:.0f} req/s")
print(f"target tiers: 100k/500k/1M ev/s require sharded docker deploy (see docs/performance.md)")
