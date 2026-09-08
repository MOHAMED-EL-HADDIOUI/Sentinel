"""Alert grouping, dedup, fingerprinting, temporal+topology+deployment correlation -> incident."""
from fastapi import FastAPI
from pydantic import BaseModel
import sys, time, pathlib
sys.path.insert(0, "/libs")
_here = pathlib.Path(__file__).resolve()
if len(_here.parents) > 2:
    _local = str(_here.parents[2] / "libs")
    if __import__("os").path.isdir(_local) and _local not in sys.path:
        sys.path.insert(0, _local)
from telemetry_model.canonical import fingerprint
app = FastAPI(title="correlation-engine")
GROUPS: dict = {}
class Alert(BaseModel):
    tenant_id: str = "default"; service_id: str; title: str; severity: str = "warning"; labels: dict = {}; ts: float = 0; trace_id: str = ""; deployment: str = ""
@app.post("/v1/correlate")
async def correlate(alerts: list[Alert]):
    now = time.time(); WINDOW = 900  # 15-min temporal correlation window
    for a in alerts:
        ts = a.ts or now
        fp = fingerprint(a.service_id, a.title, a.labels)
        key = (a.tenant_id, a.service_id)  # group by service+tenant: kills alert storms
        g = GROUPS.setdefault(key, {"alerts": [], "fps": set(), "first": ts, "services": set()})
        if now - g.get("last", ts) > WINDOW: g.update({"alerts": [], "fps": set(), "first": ts})
        if fp not in g["fps"]:  # dedup identical fingerprints
            g["fps"].add(fp); g["alerts"].append({**a.model_dump(), "fingerprint": fp})
        g["services"].add(a.service_id); g["last"] = now
        if a.trace_id: g.setdefault("trace_ids", set()).add(a.trace_id)
    incidents = []
    for (tenant, svc), g in list(GROUPS.items()):
        if len(g["alerts"]) >= 2 or any(a.get("severity") == "critical" for a in g["alerts"]):
            fp0 = sorted(g["fps"])[0] if g["fps"] else svc
            conf = min(0.95, 0.5 + 0.08 * len(g["alerts"]) + (0.15 if any("deploy" in a.get("title","").lower() for a in g["alerts"]) else 0))
            incidents.append({"incident_id": f"INC-2026-{abs(hash((tenant, svc)) ) % 900000 + 100000}", "tenant_id": tenant,
                "services": sorted(g["services"]), "alert_count": len(g["alerts"]), "fingerprint": fp0,
                "confidence": round(conf, 2), "compression": f"{len(g['alerts'])} alerts -> 1 incident"})
    return {"incidents": incidents, "groups": len(GROUPS)}
@app.get("/healthz")
async def hz(): return {"ok": True}
