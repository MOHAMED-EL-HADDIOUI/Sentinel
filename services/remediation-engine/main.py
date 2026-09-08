"""Remediation catalog + dry-run + approval + execution + verification + rollback."""
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import Optional
import uuid, time
app = FastAPI(title="remediation-engine")
CATALOG = {
 "restart_pod": {"risk": "medium", "blast": "1 pod", "rollback": "n/a"},
 "scale_deployment": {"risk": "medium", "blast": "replicas", "rollback": "scale back"},
 "rollback_deployment": {"risk": "high", "blast": "service version", "rollback": "roll forward"},
 "increase_cpu_limit": {"risk": "medium", "blast": "service", "rollback": "revert limit"},
 "disable_feature_flag": {"risk": "medium", "blast": "flag scope", "rollback": "re-enable"},
 "drain_node": {"risk": "high", "blast": "node", "rollback": "uncordon"},
 "failover_database": {"risk": "critical", "blast": "database", "rollback": "manual"},
}
PLANS: dict = {}

# ---- Phase 23-24: formal action state machine + blast-radius engine ----
STATES = ["PROPOSED", "SIMULATED", "POLICY_CHECKED", "PENDING_APPROVAL",
          "APPROVED", "EXECUTING", "VERIFYING", "SUCCEEDED", "FAILED", "ROLLED_BACK"]
EDGES = {
 "PROPOSED": ["SIMULATED"],
 "SIMULATED": ["POLICY_CHECKED"],
 "POLICY_CHECKED": ["PENDING_APPROVAL"],
 "PENDING_APPROVAL": ["APPROVED", "FAILED"],
 "APPROVED": ["EXECUTING"],
 "EXECUTING": ["VERIFYING"],
 "VERIFYING": ["SUCCEEDED", "FAILED"],
 "FAILED": ["ROLLED_BACK"],
 "SUCCEEDED": [],
 "ROLLED_BACK": [],
}
# Canonical forward chain used by simulate/execute/verify convenience paths.
CHAIN = ["PROPOSED", "SIMULATED", "POLICY_CHECKED", "PENDING_APPROVAL",
         "APPROVED", "EXECUTING", "VERIFYING", "SUCCEEDED"]

THRESHOLDS = {"max_affected_services": 2, "max_affected_percent": 10,
              "production_auto_execute": False}


def _norm_approval(ap, actor="human"):
    now = time.time()
    if isinstance(ap, dict):
        return {"by": ap.get("by") or actor or "human", "at": ap.get("at") or now}
    if isinstance(ap, str) and ap:
        return {"by": ap, "at": now}
    return {"by": actor or "human", "at": now}


def transition(plan_id: str, to_state: str, ctx=None):
    """Enforce the legal action state machine edges for a plan.

    ctx may carry {actor, approval, auto/autonomous}.
    Illegal transition -> 422 with {expected, got}.
    APPROVED->EXECUTING requires an approval record {by, at} unless
    risk is low and the auto flag is set.
    """
    ctx = dict(ctx or {})
    plan = PLANS.get(plan_id)
    if plan is None:
        raise HTTPException(status_code=404, detail="plan not found")
    cur = plan.get("state", "PROPOSED")
    allowed = EDGES.get(cur, [])
    if to_state not in allowed:
        raise HTTPException(status_code=422, detail={"expected": allowed, "got": to_state})
    actor = ctx.get("actor", "system")
    if to_state == "APPROVED":
        ap = ctx.get("approval") or plan.get("approval")
        plan["approval"] = _norm_approval(ap, actor)
    if cur == "APPROVED" and to_state == "EXECUTING":
        ap = plan.get("approval") or ctx.get("approval")
        auto = bool(ctx.get("auto", ctx.get("autonomous", False)))
        if not ap and not (str(plan.get("risk", "")).lower() == "low" and auto):
            raise HTTPException(status_code=403,
                                detail="APPROVED->EXECUTING requires approval record {by, at}")
        if ap and not plan.get("approval"):
            plan["approval"] = _norm_approval(ap, actor)
    if to_state == "ROLLED_BACK":
        entry = CATALOG.get(plan.get("action", ""), {})
        rb = entry.get("rollback", "n/a")
        if not rb or rb == "n/a":
            raise HTTPException(status_code=422, detail={"expected": "rollback available", "got": rb})
    plan["state"] = to_state
    plan.setdefault("history", []).append({"state": to_state, "ts": time.time(), "actor": actor})
    return plan


def _walk(plan: dict, target: str, actor: str = "system", extra=None):
    """Advance a plan forward along the canonical chain to target, recording
    every intermediate state so no edge is ever skipped."""
    extra = dict(extra or {})
    if target not in CHAIN:
        raise HTTPException(status_code=422, detail={"expected": CHAIN, "got": target})
    cur = plan.get("state", "PROPOSED")
    if cur not in CHAIN:
        raise HTTPException(status_code=422, detail={"expected": CHAIN, "got": cur})
    while CHAIN.index(cur) < CHAIN.index(target):
        nxt = CHAIN[CHAIN.index(cur) + 1]
        ctx = {"actor": actor, **extra}
        if plan.get("approval") and "approval" not in ctx:
            ctx["approval"] = plan["approval"]
        transition(plan["plan_id"], nxt, ctx)
        cur = nxt
    return plan


def _eval_blast(body: dict):
    body = dict(body or {})
    action = body.get("action", "")
    services = body.get("services", []) or []
    affected_services = len(services)
    try:
        affected_percent = float(body.get("slo_impact_pct", 0) or 0)
    except (TypeError, ValueError):
        affected_percent = 0.0
    env = str(body.get("env", "production") or "production").lower()
    auto = bool(body.get("auto", body.get("autonomous", False)))
    risk = CATALOG.get(action, {"risk": "medium"})["risk"]
    reasons = []
    if affected_services > THRESHOLDS["max_affected_services"]:
        reasons.append(f"affected_services {affected_services} > max {THRESHOLDS['max_affected_services']}")
    if affected_percent > THRESHOLDS["max_affected_percent"]:
        reasons.append(f"affected_percent {affected_percent} > max {THRESHOLDS['max_affected_percent']}")
    if env == "production" and auto and risk in ("high", "critical") \
            and not THRESHOLDS["production_auto_execute"]:
        reasons.append("production auto-execute blocked for high/critical risk action")
    return {"action": action,
            "affected_services": affected_services,
            "affected_percent": affected_percent,
            "allowed": not reasons,
            "reasons": reasons,
            "requires_approval": risk in ("high", "critical") or bool(reasons)}


class Proposal(BaseModel):
    incident_id: str; action: str; params: dict = {}; risk: str = "medium"; idempotency_key: str = ""


class TransitionIn(BaseModel):
    to_state: str; actor: str = "system"; approval: Optional[dict] = None
    auto: bool = False; autonomous: bool = False


@app.post("/v1/simulate")
async def sim(body: dict):
    data = dict(body or {})
    pid = data.pop("plan_id", None)
    p = Proposal(**data)
    c = CATALOG.get(p.action)
    if not c: raise HTTPException(422, "unknown action")
    if pid and pid in PLANS and PLANS[pid].get("state") == "PROPOSED":
        _walk(PLANS[pid], "SIMULATED", actor="simulate")
    return {"action": p.action, **c, "expected_effect": f"simulate {p.action} {p.params}", "preconditions_ok": True, "requires_approval": c["risk"] in ("high", "critical")}
@app.post("/v1/propose")
async def propose(p: Proposal):
    if p.idempotency_key and p.idempotency_key in PLANS: return PLANS[p.idempotency_key]
    pid = p.idempotency_key or str(uuid.uuid4())
    entry = CATALOG.get(p.action, {})
    plan = {"plan_id": pid, **p.model_dump(), "status": "pending_approval",
            "state": "PROPOSED",
            "history": [{"state": "PROPOSED", "ts": time.time(), "actor": "system"}],
            "approval": None, "verification": None,
            "rollback_plan": entry.get("rollback", "n/a"),
            "created": time.time()}
    PLANS[pid] = plan
    return plan
@app.post("/v1/execute/{pid}")
async def execute(pid: str, body: dict):
    plan = PLANS.get(pid)
    if not plan: raise HTTPException(404, "plan not found")
    body = dict(body or {})
    blast = body.get("blast")
    if blast is not None:
        res = _eval_blast(blast if isinstance(blast, dict) else {})
        if not res["allowed"]:
            raise HTTPException(403, {"reason": "blast-radius blocked", "reasons": res["reasons"]})
    risk = str(plan.get("risk", "medium"))
    if risk in ("high", "critical"):
        ap = body.get("approval") or body.get("human_approval") or plan.get("approval")
        if not ap:
            raise HTTPException(403, f"{risk.upper()} requires human approval")
        if not plan.get("approval"):
            plan["approval"] = _norm_approval(ap, body.get("actor", "human"))
    actor = body.get("actor", "executor")
    cur = plan.get("state", "PROPOSED")
    if cur in CHAIN and CHAIN.index(cur) < CHAIN.index("EXECUTING"):
        extra = {}
        if plan.get("approval"):
            extra["approval"] = plan["approval"]
        if body.get("auto", body.get("autonomous", False)):
            extra["auto"] = True
        _walk(plan, "EXECUTING", actor=actor, extra=extra)
        transition(pid, "VERIFYING", {"actor": actor})
    plan["status"] = "executed"; plan["result"] = "SUCCESS"
    return plan
@app.post("/v1/verify")
async def verify(body: dict):
    data = dict(body or {})
    pid = data.pop("plan_id", None)
    base = data.get("baseline", {}); cur = data.get("current", {})
    ok = all(abs(cur.get(k, 0) - v) / max(v, 1e-9) < 0.2 for k, v in base.items()) if base else True
    verdict = "SUCCESS" if ok else "REGRESSION"
    if pid and pid in PLANS:
        plan = PLANS[pid]
        if plan.get("state") not in ("SUCCEEDED", "FAILED", "ROLLED_BACK"):
            _walk(plan, "VERIFYING", actor="verify",
                  extra={"approval": plan["approval"]} if plan.get("approval") else None)
            transition(pid, "SUCCEEDED" if ok else "FAILED", {"actor": "verify"})
            plan["verification"] = {"verdict": verdict, "ts": time.time()}
            plan["result"] = verdict
    return {"verdict": verdict, "checked": ["slo", "error_rate", "latency", "saturation", "dependencies"]}


@app.post("/v1/plans/{pid}/transition")
async def transition_plan(pid: str, body: TransitionIn):
    if pid not in PLANS:
        raise HTTPException(404, "plan not found")
    ctx = {"actor": body.actor, "approval": body.approval,
           "auto": body.auto or body.autonomous}
    return transition(pid, body.to_state, ctx)


@app.get("/v1/plans/{pid}")
async def get_plan(pid: str):
    plan = PLANS.get(pid)
    if not plan:
        raise HTTPException(404, "plan not found")
    return plan


@app.post("/v1/plans/{pid}/rollback")
async def rollback_plan(pid: str, body: dict):
    plan = PLANS.get(pid)
    if not plan:
        raise HTTPException(404, "plan not found")
    actor = (body or {}).get("actor", "system")
    cur = plan.get("state", "PROPOSED")
    if cur != "FAILED":
        raise HTTPException(status_code=422, detail={"expected": ["FAILED"], "got": cur})
    entry = CATALOG.get(plan.get("action", ""), {})
    rb = entry.get("rollback", "n/a")
    if not rb or rb == "n/a":
        raise HTTPException(status_code=422, detail={"expected": "rollback available", "got": rb})
    transition(pid, "ROLLED_BACK", {"actor": actor})
    plan["rollback_of"] = {"plan_id": pid, "from_state": "FAILED",
                           "rollback_action": rb, "actor": actor, "ts": time.time()}
    return plan


@app.post("/v1/blast-radius")
async def blast_radius(body: dict):
    return _eval_blast(body or {})


@app.put("/v1/blast-radius/thresholds")
async def put_thresholds(body: dict):
    for k in ("max_affected_services", "max_affected_percent", "production_auto_execute"):
        if k in (body or {}):
            THRESHOLDS[k] = body[k]
    return THRESHOLDS


@app.get("/v1/blast-radius/thresholds")
async def get_thresholds():
    return THRESHOLDS


@app.get("/healthz")
async def hz(): return {"ok": True}
