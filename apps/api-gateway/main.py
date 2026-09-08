"""Sentinel API gateway: REST externally, tenant isolation, RBAC, SSE realtime."""
from fastapi import FastAPI, Depends, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel
import sys, time, uuid, json, asyncio, os, pathlib
sys.path.insert(0, "/libs")
_here = pathlib.Path(__file__).resolve()
if len(_here.parents) > 2:
    _local = str(_here.parents[2] / "libs")
    if os.path.isdir(_local) and _local not in sys.path:
        sys.path.insert(0, _local)
from auth.rbac import current_principal, require_perm, tenant_guard, make_token
from observability.metrics import INGEST
try:
    from resilience.retry import RateLimiter
except Exception:
    RateLimiter = None
import time as _t
_rate_limiters: dict = {}
def rate_limit(route: str, per_sec: float = 100.0, burst: int = 200):
    async def dep(request: Request, p=Depends(current_principal)):
        if RateLimiter is None:
            return p
        lim = _rate_limiters.get(route)
        if lim is None:
            lim = _rate_limiters[route] = RateLimiter(per_sec, burst)
        ok, retry_after = lim.allow(p.get("tenant", "?") + ":" + route)
        if not ok:
            raise HTTPException(429, f"rate limited on {route}; retry after {retry_after:.1f}s",
                                headers={"Retry-After": str(int(retry_after) + 1)})
        return p
    return dep
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST
from fastapi.responses import Response
import httpx

if os.environ.get("ENV", "dev") == "production" and os.environ.get("JWT_SECRET", "dev-secret-change-me") == "dev-secret-change-me":
    raise RuntimeError("refusing to start with default JWT_SECRET in production")
app = FastAPI(title="Sentinel API", version="v1")
app.add_middleware(CORSMiddleware, allow_origins=os.environ.get("ALLOWED_ORIGINS", "http://localhost:3000,http://localhost:3001").split(","), allow_credentials=True, allow_methods=["*"], allow_headers=["*"])
INCIDENTS: dict = {}
ANOMALIES: list = []
TOPO = {"nodes": [], "edges": []}
AUDIT: list = []
def audit(actor, action, target, tenant, before=None, after=None):
    AUDIT.append({"actor": actor, "action": action, "target": target, "tenant_id": tenant,
                  "before": before, "after": after, "ts": time.time()})

@app.middleware("http")
async def rid(request: Request, call_next):
    rid = request.headers.get("x-request-id", str(uuid.uuid4()))
    resp = await call_next(request)
    resp.headers["x-request-id"] = rid
    return resp

@app.exception_handler(HTTPException)
async def herr(req, exc: HTTPException):
    return JSONResponse({"code": exc.status_code, "message": exc.detail, "request_id": req.headers.get("x-request-id", ""), "details": {}},
                        status_code=exc.status_code, headers=dict(exc.headers or {}))

@app.get("/healthz")
async def hz(): return {"ok": True, "version": "v1"}
@app.get("/readyz")
async def rz(): return {"ready": True}
@app.get("/metrics")
async def met(): return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

class TokenReq(BaseModel):
    sub: str = "operator"; tenant: str = "default"; roles: list = ["admin"]
@app.post("/v1/auth/token")
async def token(r: TokenReq): return {"token": make_token(r.sub, r.tenant, r.roles)}

@app.post("/v1/telemetry/logs")
async def ingest_logs(body: dict, p=Depends(current_principal), _rl=Depends(rate_limit("telemetry.logs", 500, 1000))):
    tenant_guard(p["tenant"], body.get("tenant_id", p["tenant"]))
    INGEST.labels(tenant=p["tenant"], type="LOG").inc()
    return {"accepted": 1, "id": str(uuid.uuid4())}

class Incident(BaseModel):
    title: str; severity: str = "warning"; service_id: str = "checkout"; confidence: float = 0.0; evidence: list = []
@app.get("/v1/incidents")
async def list_inc(p=Depends(require_perm("read"))):
    mine = [i for i in INCIDENTS.values() if i.get("tenant_id") == p["tenant"]]
    return {"data": mine, "pagination": {"page": 1, "pageSize": 50, "totalItems": len(mine)}}
@app.post("/v1/incidents", status_code=201)
async def create_inc(i: Incident, p=Depends(require_perm("investigate"))):
    iid = f"INC-2026-{len(INCIDENTS)+1:06d}"
    obj = {"incident_id": iid, "tenant_id": p["tenant"], **i.model_dump(), "status": "open", "timeline": [{"ts": time.time(), "msg": "incident created"}]}
    INCIDENTS[iid] = obj
    audit(p["sub"], "incident.create", iid, p["tenant"], before=None, after=obj)
    return obj
@app.get("/v1/incidents/{iid}")
async def get_inc(iid: str, p=Depends(require_perm("read"))):
    if iid not in INCIDENTS: raise HTTPException(404, "not found")
    tenant_guard(p["tenant"], INCIDENTS[iid].get("tenant_id", ""))
    return INCIDENTS[iid]
@app.get("/v1/anomalies")
async def anoms(p=Depends(require_perm("read"))): return {"data": ANOMALIES[-100:]}
@app.get("/v1/audit")
async def get_audit(p=Depends(require_perm("read"))):
    return {"data": [a for a in AUDIT if a["tenant_id"] == p["tenant"]][-100:]}
@app.get("/v1/topology")
async def topo(p=Depends(require_perm("read"))): return TOPO
@app.get("/v1/slos")
async def slos(p=Depends(require_perm("read"))):
    return {"data": [{"name": "checkout-availability", "sli": 0.998, "target": 0.999, "burn_rate": 1.4, "budget_remaining": 0.62}]}
@app.get("/v1/stream")
async def stream(request: Request, p=Depends(require_perm("read"))):
    last = int(request.headers.get("last-event-id", "0") or 0)
    async def gen():
        yield ": connected — resume with Last-Event-ID\n\n"
        seq = last
        for k in range(max(0, last), max(0, last) + 5):
            seq += 1
            yield f"id: {seq}\nevent: incident.tick\ndata: {json.dumps({'tick': k, 'health': 'DEGRADED' if INCIDENTS else 'HEALTHY'})}\n\n"
            await asyncio.sleep(1)
        yield f"id: {seq + 1}\nevent: heartbeat\ndata: {json.dumps({'alive': True})}\n\n"
    return StreamingResponse(gen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
@app.post("/v1/query/clickhouse")
async def q(body: dict, p=Depends(require_perm("read"))):
    q = body.get("query", "")
    if not q.strip().lower().startswith("select"): raise HTTPException(422, "read-only queries only")
    if "tenant_id" not in q.lower(): raise HTTPException(422, "tenant isolation: query must filter tenant_id")
    return {"rows": [], "note": "guard passed; wire CLICKHOUSE_HOST in prod"}

# ---- service proxies: gateway injects tenant, enforces RBAC, audits, maps downstream errors ----
SERVICES = {
    "topology": os.environ.get("TOPOLOGY_URL", "http://localhost:8083"),
    "anomaly": os.environ.get("ANOMALY_URL", "http://localhost:8081"),
    "correlation": os.environ.get("CORRELATION_URL", "http://localhost:8082"),
    "rca": os.environ.get("RCA_URL", "http://localhost:8084"),
    "investigation": os.environ.get("INVESTIGATION_URL", "http://localhost:8085"),
    "remediation": os.environ.get("REMEDIATION_URL", "http://localhost:8086"),
    "policy": os.environ.get("POLICY_URL", "http://localhost:8087"),
    "notify": os.environ.get("NOTIFY_URL", "http://localhost:8088"),
    "model": os.environ.get("MODEL_GATEWAY_URL", "http://localhost:8089"),
}
async def proxy(svc: str, method: str, path: str, body: dict | None, p: dict, perm: str, audit_action: str):
    if perm not in _perms_of(p): raise HTTPException(403, f"missing permission {perm}")
    if isinstance(body, dict) and "tenant_id" not in body: body["tenant_id"] = p["tenant"]
    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(connect=3.0, read=30.0, write=10.0, pool=5.0)) as c:
            r = await c.request(method, SERVICES[svc] + path, json=body)
    except httpx.HTTPError as e:
        raise HTTPException(502, f"{svc} unavailable: {e}")
    if r.status_code >= 400:
        raise HTTPException(r.status_code if r.status_code < 500 else 502, f"{svc} error: {r.text[:500]}")
    out = r.json() if r.content else {}
    audit(p["sub"], audit_action, f"{svc}{path}", p["tenant"], before=None, after={"status": r.status_code})
    return out
def _perms_of(p: dict) -> set:
    from auth.rbac import ROLE_PERMS
    out = set()
    for r in p.get("roles", []): out |= ROLE_PERMS.get(r, set())
    return out

@app.get("/v1/graph")
async def graph(p=Depends(require_perm("read"))): return await proxy("topology", "GET", "/v1/graph", None, p, "read", "topology.read")
@app.post("/v1/detect")
async def detect(body: dict, p=Depends(require_perm("investigate")), _rl=Depends(rate_limit("detect", 20, 40))): return await proxy("anomaly", "POST", "/v1/detect", body, p, "investigate", "anomaly.detect")
@app.post("/v1/rca/analyze")
async def rca_analyze(body: dict, p=Depends(require_perm("investigate"))): return await proxy("rca", "POST", "/v1/rca", body, p, "investigate", "rca.analyze")
@app.post("/v1/investigate")
async def investigate(body: dict, p=Depends(require_perm("investigate")), _rl=Depends(rate_limit("investigate", 5, 10))): return await proxy("investigation", "POST", "/v1/investigate", body, p, "investigate", "ai.investigate")
@app.post("/v1/remediations/simulate")
async def rem_sim(body: dict, p=Depends(require_perm("approve"))): return await proxy("remediation", "POST", "/v1/simulate", body, p, "approve", "remediation.simulate")
@app.post("/v1/remediations/propose")
async def rem_propose(body: dict, p=Depends(require_perm("approve")), _rl=Depends(rate_limit("remediations", 2, 5))): return await proxy("remediation", "POST", "/v1/propose", body, p, "approve", "remediation.propose")
@app.post("/v1/remediations/execute/{pid}")
async def rem_exec(pid: str, body: dict, p=Depends(require_perm("execute")), _rl=Depends(rate_limit("remediations", 2, 5))): return await proxy("remediation", "POST", f"/v1/execute/{pid}", body, p, "execute", "remediation.execute")
@app.post("/v1/notify/send")
async def notify_send(body: dict, p=Depends(require_perm("investigate")), _rl=Depends(rate_limit("notify", 10, 20))): return await proxy("notify", "POST", "/v1/notify", body, p, "investigate", "notify.send")
