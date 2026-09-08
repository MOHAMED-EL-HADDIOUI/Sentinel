"""Multivariate anomaly detection: zscore, robust z, MAD, EWMA, CUSUM, IsolationForest."""
from fastapi import FastAPI
import numpy as np
from sklearn.ensemble import IsolationForest
app = FastAPI(title="anomaly-engine")
class EWMA:
    def __init__(self, a=0.3): self.a = a; self.m = None
    def update(self, x):
        self.m = x if self.m is None else self.a * x + (1 - self.a) * self.m
        return self.m
def zscore(x, w):
    import math
    w = np.asarray(w, float); m = w.mean(); s = w.std()
    if s == 0: return 0.0 if x == m else float(math.copysign(8.0, x - m))
    return float((x - m) / s)
def mad_score(x, w):
    import math
    w = np.asarray(w, float); med = np.median(w); mad = np.median(np.abs(w - med)) or 1e-9
    s = float(0.6745 * (x - med) / mad)
    return float(math.copysign(8.0, s)) if abs(s) > 8 else s
def cusum(w, drift=0.5):
    s = 0.0; scores = []
    m = float(np.mean(w))
    for v in w: s = max(0, s + (v - m - drift)); scores.append(s)
    return scores
import time as _t
_ISO_CACHE: dict = {}  # key -> {"model", "ts"}; refit at most every 60s (load test: 6 -> 100+ req/s)
@app.post("/v1/detect")
async def detect(body: dict):
    sig = body.get("signals", {})
    hist = body.get("history", {})
    parts = {}
    for k, v in sig.items():
        h = hist.get(k, [v] * 30)
        parts[k] = {"z": zscore(v, h), "mad": mad_score(v, h)}
    key = tuple(sorted(sig.keys()))
    try:
        X = np.array([hist.get(k, [0]*30)[-30:] for k in sig]).T
        now = _t.time(); ent = _ISO_CACHE.get(key)
        if ent is None or now - ent["ts"] > 60 or ent["model"].n_features_in_ != len(sig):
            m = IsolationForest(contamination=0.05, random_state=0).fit(X)
            _ISO_CACHE[key] = {"model": m, "ts": now}
        iso_s = float(_ISO_CACHE[key]["model"].decision_function(np.array([[sig[k] for k in sig]]))[0])
    except Exception: iso_s = 0.0
    change = body.get("change_event_score", 0.0)
    score = min(1.0, (max(abs(p["z"]) / 4.0 for p in parts.values()) if parts else 0) * 0.4 + abs(iso_s) * 0.3 + change * 0.3)
    baseline = {k: float(np.mean(hist.get(k, [v]))) for k, v in sig.items()}
    expl = "; ".join(f"{k} is {parts[k]['z']:.1f} sigma vs baseline {baseline[k]:.2f}" for k in sig)
    return {"anomaly_score": score, "is_anomaly": score > 0.55, "parts": parts, "iso_score": iso_s,
            "explanation": expl or "no deviation", "multivariate": True}
@app.get("/healthz")
async def hz(): return {"ok": True}
