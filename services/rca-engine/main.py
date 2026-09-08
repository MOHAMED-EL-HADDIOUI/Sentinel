"""Deterministic RCA pipeline: timeline -> entities -> changes -> graph traversal -> correlations -> hypotheses -> scoring -> LLM synthesis."""
from fastapi import FastAPI
from pydantic import BaseModel
import time
app = FastAPI(title="rca-engine")
CAUSAL: dict = {}  # (src,dst) -> {time_lag, confidence, evidence_count, correlation_strength, historical_support}
WEIGHTS = {"temporal": 0.2, "dependency": 0.15, "blast": 0.1, "metric": 0.15, "trace": 0.1, "log": 0.05, "change": 0.15, "history": 0.1}
CF_WEIGHT = 0.1
class Hypothesis(BaseModel):
    cause: str; temporal: float = 0; dependency: float = 0; blast: float = 0; metric: float = 0
    trace: float = 0; log: float = 0; change: float = 0; history: float = 0
    evidence: list = []
    expected_effects: list = []
    observed: list = []
def _obs_map(observed: list) -> dict:
    m = {}
    for o in (observed or []):
        if isinstance(o, dict) and "metric" in o:
            try: m[o["metric"]] = float(o.get("change_pct", 0))
            except Exception: m[o["metric"]] = 0.0
    return m
def _dir_match(direction: str, change_pct: float) -> bool:
    d = (direction or "").lower()
    if d == "up": return change_pct > 0
    if d == "down": return change_pct < 0
    return False
def counterfactual_score(expected_effects: list, observed: list, nevidence: int = 0) -> float:
    if not expected_effects:
        return 1.0 if nevidence >= 2 else 0.5
    om = _obs_map(observed)
    total = len(expected_effects)
    match = 0
    for exp in expected_effects:
        if not isinstance(exp, dict): continue
        metric = exp.get("metric")
        if metric not in om:
            continue  # missing counts as non-match (recorded in missing_evidence)
        if _dir_match(exp.get("direction", ""), om[metric]):
            match += 1
    return round(match / total, 3) if total else (1.0 if nevidence >= 2 else 0.5)
def missing_evidence(expected_effects: list, observed: list) -> list:
    om = _obs_map(observed)
    return [e.get("metric") for e in (expected_effects or []) if isinstance(e, dict) and e.get("metric") not in om]
def _split_evidence(evidence: list):
    sup, con = [], []
    for e in (evidence or []):
        if isinstance(e, dict) and e.get("contradicts") is True:
            con.append(e)
        else:
            sup.append(e)
    return sup, con
def score(h: Hypothesis):
    base = (h.temporal*WEIGHTS["temporal"]+h.dependency*WEIGHTS["dependency"]+h.blast*WEIGHTS["blast"]+h.metric*WEIGHTS["metric"]+h.trace*WEIGHTS["trace"]+h.log*WEIGHTS["log"]+h.change*WEIGHTS["change"]+h.history*WEIGHTS["history"])
    cf = counterfactual_score(h.expected_effects, h.observed, len(h.evidence))
    # normalized so max stays 1.0; preserves existing happy paths (all-ones -> ~0.95-1.0)
    norm = (base + cf * CF_WEIGHT) / (1.0 + CF_WEIGHT)
    return round(norm, 3)
def detail(h: Hypothesis) -> dict:
    s = score(h)
    nev = len(h.evidence)
    conf = min(s, 0.3 + 0.1 * nev)
    sup, con = _split_evidence(h.evidence)
    miss = missing_evidence(h.expected_effects, h.observed)
    return {"cause": h.cause, "score": s, "confidence": round(conf, 3), "evidence": h.evidence,
            "supporting_evidence": sup, "contradicting_evidence": con, "missing_evidence": miss}
@app.post("/v1/causal/edge")
async def edge(body: dict):
    CAUSAL[(body["src"], body["dst"])] = {k: body.get(k, 0) for k in ("time_lag","confidence","evidence_count","correlation_strength","historical_support")}
    return {"ok": True}
@app.post("/v1/rca")
async def rca(body: dict):
    iid = body.get("incident_id", "INC-0")
    hyps = [Hypothesis(**h) for h in body.get("hypotheses", [])]
    ranked = sorted([detail(h) for h in hyps], key=lambda x: -x["score"])
    top = ranked[0] if ranked else {"cause": "unknown", "score": 0.0, "confidence": 0.0, "evidence": [],
                                    "supporting_evidence": [], "contradicting_evidence": [], "missing_evidence": []}
    ambiguous = False
    if len(ranked) >= 2 and abs(ranked[0]["score"] - ranked[1]["score"]) <= 0.05:
        ambiguous = True
    if not ranked or top["score"] < 0.35:
        return {"incident_id": iid, "summary": "insufficient evidence", "probable_root_cause": "unknown",
                "confidence": 0.0, "impact": {}, "timeline": body.get("timeline", []), "evidence": [],
                "causal_chain": [], "alternative_hypotheses": ranked[1:3], "recommended_actions": [], "risk_level": "low",
                "ambiguous": False}
    chain = body.get("causal_chain", [top["cause"]])
    return {"incident_id": iid, "summary": f"{top['cause']} likely caused incident {iid}",
            "probable_root_cause": top["cause"], "confidence": top["score"],
            "impact": body.get("impact", {}), "timeline": body.get("timeline", []),
            "evidence": top["evidence"], "causal_chain": chain,
            "alternative_hypotheses": ranked[1:3], "recommended_actions": body.get("recommended_actions", []),
            "risk_level": body.get("risk_level", "high"), "ambiguous": ambiguous,
            "hypotheses": ranked}
@app.post("/v1/counterfactual")
async def counterfactual(body: dict):
    expected = body.get("expected_effects", [])
    observed = body.get("observed", [])
    cause = body.get("cause", "unknown")
    om = _obs_map(observed)
    details = []
    match = 0
    total = len(expected) if expected else 0
    for exp in (expected or []):
        if not isinstance(exp, dict): continue
        metric = exp.get("metric", "")
        direction = exp.get("direction", "")
        if metric in om:
            chg = om[metric]
            m = _dir_match(direction, chg)
            if m: match += 1
            details.append({"metric": metric, "expected": direction, "observed_change": chg, "match": m})
        else:
            details.append({"metric": metric, "expected": direction, "observed_change": None, "match": False, "missing": True})
    if not expected:
        consistency = 0.5
        verdict = "inconclusive"
    else:
        consistency = round(match / total, 3) if total else 0.5
        if consistency >= 0.75:
            verdict = "supported"
        elif consistency <= 0.25:
            verdict = "contradicted"
        else:
            verdict = "inconclusive"
    return {"cause": cause, "consistency": consistency, "verdict": verdict, "details": details}
@app.get("/healthz")
async def hz(): return {"ok": True}
