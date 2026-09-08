"""Policy language: who/what/cluster/ns/hours/env/risk. Default READ-ONLY."""
from fastapi import FastAPI
from pydantic import BaseModel
import datetime
app = FastAPI(title="policy-engine")
RISK_ORDER = {"low": 0, "medium": 1, "high": 2, "critical": 3}
class Check(BaseModel):
    action: str; environment: str = "production"; risk: str = "medium"; role: str = "operator"
    hour: int = 12; autonomous: bool = False
@app.post("/v1/check")
async def check(c: Check):
    if c.risk == "critical": return {"allow": False, "approval": "required", "reason": "CRITICAL always needs human"}
    if c.action in ("restart_pod", "scale_deployment") and c.risk in ("low", "medium") and c.autonomous:
        return {"allow": True, "approval": "auto", "reason": "low/medium allowlisted"}
    if c.role in ("admin", "approver"): return {"allow": True, "approval": "required" if RISK_ORDER[c.risk] >= 2 else "auto", "reason": "role permits"}
    return {"allow": False, "approval": "required", "reason": "default deny"}
@app.get("/healthz")
async def hz(): return {"ok": True}
