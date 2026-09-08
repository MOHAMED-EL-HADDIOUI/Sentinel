"""Phase 31: read-only performance profiling (stdlib + cProfile + tracemalloc).

Profiles WITHOUT modifying existing code and WITHOUT starting servers:
  (a) canonical event normalization throughput (TelemetryEvent batch)
  (b) feature percentiles (workers/feature-workers/worker.py)
  (c) anomaly detect path (pure zscore/mad_score + TestClient end-to-end on anomaly app)
  (d) correlation of 100 alerts (TestClient on correlation app)
  (e) gateway incident CRUD (TestClient on api-gateway app)

Service modules are imported by file path (importlib + sys.modules) because
hyphenated dirs (telemetry-model, feature-workers, anomaly-engine, ...) are
not importable as packages.

Output: JSON to stdout:
  {component: {ops_s|req_s, p50_ms, p99_ms, peak_kb, rss_mb?, top_functions: [...]}}
Progress/logs go to stderr so stdout stays valid JSON. Must run in < 5 min.
"""
import cProfile
import importlib.util
import io
import json
import os
import pstats
import random
import statistics
import sys
import time
import tracemalloc

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO not in sys.path:
    sys.path.insert(0, REPO)
LIBS = os.path.join(REPO, "libs")
if os.path.isdir(LIBS) and LIBS not in sys.path:
    sys.path.insert(0, LIBS)

try:
    import psutil  # optional; skip RSS if absent
    _PROC = psutil.Process()
except Exception:
    psutil = None
    _PROC = None


def log(msg):
    print(f"[profile] {msg}", file=sys.stderr, flush=True)


def load(rel, name):
    p = os.path.join(REPO, *rel.split("/"))
    spec = importlib.util.spec_from_file_location(name, p)
    m = importlib.util.module_from_spec(spec)
    sys.modules[name] = m
    spec.loader.exec_module(m)
    return m


def pct(xs, p):
    if not xs:
        return 0.0
    s = sorted(xs)
    k = (len(s) - 1) * p / 100.0
    f = int(k)
    c = min(f + 1, len(s) - 1)
    return (s[f] + (s[c] - s[f]) * (k - f)) * 1000.0  # ms


def bench(fn, iters, warmup=5):
    """Time fn() per-iteration; returns list of per-op seconds."""
    for _ in range(warmup):
        fn()
    dts = []
    for _ in range(iters):
        t0 = time.perf_counter()
        fn()
        dts.append(time.perf_counter() - t0)
    return dts


def bench_profiled(fn, iters, warmup=5):
    """bench() wrapped in cProfile + tracemalloc; returns (dts, top5, peak_kb)."""
    for _ in range(warmup):
        fn()
    tracemalloc.start()
    pr = cProfile.Profile()
    pr.enable()
    dts = []
    for _ in range(iters):
        t0 = time.perf_counter()
        fn()
        dts.append(time.perf_counter() - t0)
    pr.disable()
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    s = io.StringIO()
    ps = pstats.Stats(pr, stream=s).sort_stats("cumulative")
    ps.print_stats(8)
    top = []
    for func, (cc, nc, tt, ct, callers) in list(ps.stats.items())[:5]:
        fname, lineno, funcname = func
        top.append(f"{funcname} ({os.path.basename(fname)}:{lineno}) "
                   f"ncalls={nc} tottime={tt:.4f}s cumtime={ct:.4f}s")
    return dts, top, peak / 1024.0


def rss_mb():
    if _PROC is None:
        return None
    try:
        return round(_PROC.memory_info().rss / 1024 / 1024, 1)
    except Exception:
        return None


def main():
    random.seed(0)
    out = {}
    rss0 = rss_mb()

    # ---- load modules (read-only, no servers started) ----
    log("loading modules by file path ...")
    canon = load("libs/telemetry-model/canonical.py", "prof_canonical")
    feat = load("workers/feature-workers/worker.py", "prof_features")
    anom = load("services/anomaly-engine/main.py", "prof_anomaly")
    corr = load("services/correlation-engine/main.py", "prof_correlation")
    gwmod = load("apps/api-gateway/main.py", "prof_gateway")
    from fastapi.testclient import TestClient
    ca, cc, cg = TestClient(anom.app), TestClient(corr.app), TestClient(gwmod.app)

    # ---- (a) canonical normalization throughput ----
    log("bench canonical normalization ...")
    events = [
        canon.TelemetryEvent(
            tenant_id="t%d" % (i % 4), service_id="svc%d" % (i % 8),
            attributes={"service.name": "svc", "api_key": "sekret-%d" % i, "k": "v"},
            payload={"msg": "hello %d" % i, "password": "pw-%d" % i, "n": i},
        )
        for i in range(200)
    ]
    state = {"i": 0}

    def op_canon():
        e = events[state["i"] % len(events)]
        state["i"] += 1
        e.normalized()
        canon.fingerprint(e.service_id, "cpu high", {"az": "a"})

    dts, top, peak = bench_profiled(op_canon, 2000, warmup=50)
    out["canonical_normalize"] = {
        "ops_s": round(len(dts) / sum(dts), 1),
        "p50_ms": round(pct(dts, 50), 4),
        "p99_ms": round(pct(dts, 99), 4),
        "peak_kb": round(peak, 1),
        "top_functions": top,
    }

    # ---- (b) feature percentiles ----
    log("bench feature percentiles ...")
    lat = [random.expovariate(1 / 120.0) for _ in range(1000)]
    errs = [1 if random.random() < 0.01 else 0 for _ in range(1000)]

    def op_feat():
        feat.features(lat, errs, 1000, 2000)

    dts, top, peak = bench_profiled(op_feat, 300, warmup=10)
    out["feature_percentiles"] = {
        "ops_s": round(len(dts) / sum(dts), 1),
        "p50_ms": round(pct(dts, 50), 4),
        "p99_ms": round(pct(dts, 99), 4),
        "peak_kb": round(peak, 1),
        "top_functions": top,
    }

    # ---- (c1) anomaly pure functions ----
    log("bench anomaly pure functions ...")
    hist = [20.0 + random.gauss(0, 2) for _ in range(30)]

    def op_pure():
        anom.zscore(95.0, hist)
        anom.mad_score(95.0, hist)

    dts, top, peak = bench_profiled(op_pure, 2000, warmup=50)
    out["anomaly_pure"] = {
        "ops_s": round(len(dts) / sum(dts), 1),
        "p50_ms": round(pct(dts, 50), 4),
        "p99_ms": round(pct(dts, 99), 4),
        "peak_kb": round(peak, 1),
        "top_functions": top,
    }

    # ---- (c2) anomaly detect end-to-end (TestClient; IsolationForest cache warm) ----
    log("bench anomaly detect end-to-end ...")
    body = {"signals": {"cpu": 95.0, "p99": 900.0},
            "history": {"cpu": [20.0] * 30, "p99": [120.0] * 30},
            "change_event_score": 0.9}
    assert ca.post("/v1/detect", json=body).status_code == 200
    # cold (cache-miss, refit) vs warm single-shot, honest numbers
    anom._ISO_CACHE.clear()
    t0 = time.perf_counter()
    ca.post("/v1/detect", json=body)
    cold_ms = (time.perf_counter() - t0) * 1000.0

    def op_detect():
        r = ca.post("/v1/detect", json=body)
        assert r.status_code == 200

    dts, top, peak = bench_profiled(op_detect, 40, warmup=3)
    out["anomaly_detect_e2e"] = {
        "req_s": round(len(dts) / sum(dts), 1),
        "p50_ms": round(pct(dts, 50), 3),
        "p99_ms": round(pct(dts, 99), 3),
        "cold_refit_ms": round(cold_ms, 1),
        "peak_kb": round(peak, 1),
        "top_functions": top,
    }

    # ---- (d) correlation of 100 alerts ----
    log("bench correlation of 100 alerts ...")
    alerts = [{"service_id": "svc%d" % (i % 5), "title": "alert-%d" % (i % 10),
               "severity": "critical" if i % 20 == 0 else "warning",
               "labels": {"az": "a", "n": str(i)}, "tenant_id": "default"}
              for i in range(100)]
    assert cc.post("/v1/correlate", json=alerts).status_code == 200

    def op_corr():
        corr.GROUPS.clear()
        r = cc.post("/v1/correlate", json=alerts)
        assert r.status_code == 200

    dts, top, peak = bench_profiled(op_corr, 15, warmup=2)
    tot = sum(dts)
    out["correlation_100"] = {
        "req_s": round(len(dts) / tot, 1),
        "alerts_s": round(len(dts) * 100 / tot, 1),
        "p50_ms": round(pct(dts, 50), 3),
        "p99_ms": round(pct(dts, 99), 3),
        "peak_kb": round(peak, 1),
        "top_functions": top,
    }

    # ---- (e) gateway incident CRUD ----
    log("bench gateway incident CRUD ...")
    tok = cg.post("/v1/auth/token",
                  json={"sub": "prof", "tenant": "default",
                        "roles": ["admin"]}).json()["token"]
    hdr = {"Authorization": f"Bearer {tok}"}
    r0 = cg.post("/v1/incidents", json={"title": "warm"}, headers=hdr)
    assert r0.status_code == 201, r0.text

    def op_crud():
        r = cg.post("/v1/incidents", json={"title": "prof-inc"}, headers=hdr)
        iid = r.json()["incident_id"]
        cg.get(f"/v1/incidents/{iid}", headers=hdr)
        cg.get("/v1/incidents", headers=hdr)

    dts, top, peak = bench_profiled(op_crud, 30, warmup=3)
    out["gateway_incident_crud"] = {
        "req_s": round(len(dts) / sum(dts), 1),
        "p50_ms": round(pct(dts, 50), 3),
        "p99_ms": round(pct(dts, 99), 3),
        "peak_kb": round(peak, 1),
        "top_functions": top,
    }

    rss1 = rss_mb()
    out["_meta"] = {"python": sys.version.split()[0], "rss_before_mb": rss0,
                    "rss_after_mb": rss1,
                    "note": "read-only profiling; no existing code modified, no servers started"}
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
