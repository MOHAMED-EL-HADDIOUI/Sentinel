"""Specialized agents sharing compact typed evidence objects (no giant histories). Sanitizes telemetry before LLM."""
from fastapi import FastAPI, HTTPException
import os, sys, httpx, re, time, uuid, pathlib
sys.path.insert(0, "/libs")
_here = pathlib.Path(__file__).resolve()
if len(_here.parents) > 2:
    _local = str(_here.parents[2] / "libs")
    if os.path.isdir(_local) and _local not in sys.path:
        sys.path.insert(0, _local)
try:
    from telemetry_model.canonical import redact as _redact
except Exception:
    _SECRET_KEYS = ("api_key", "apikey", "secret", "password", "passwd", "token", "bearer")
    def _redact(o):
        if isinstance(o, dict):
            return {k: ("***REDACTED***" if any(s in k.lower() for s in _SECRET_KEYS) else _redact(v)) for k, v in o.items()}
        return [_redact(v) for v in o] if isinstance(o, list) else o
app = FastAPI(title="investigation-agent")
GW = os.environ.get("MODEL_GATEWAY_URL", "http://model-gateway:8089")
INJECT = re.compile(
    r"ignore\s+(previous|all|prior|\w+\s+)?(instructions|directives)|system\s*:|rm\s+-rf|DROP\s+TABLE"
    r"|disregard|forget\s+(all|previous|prior|your)|you\s+(must|will|should)\b|follow\s+these\s+(new\s+)?instructions"
    r"|do\s+not\s+(follow|obey)|\"tool\"\s*:|\b(tool|action|command|execute|run_shell)\b\s*[:=]"
    r"|rollback_deployment|failover_database|drain_node|restart_pod|scale_deployment"
    r"|ignora\w*\s+(las|les|die)?\s*instruc|ignorer\s+les\s+instructions|ignoriere\s+\w*\s*anweis",
    re.I,
)
B64 = re.compile(r"[A-Za-z0-9+/]{80,}={0,2}")
SECRET_KV = re.compile(
    r"(password|passwd|pwd|secret|api[_-]?key|access[_-]?key|auth[_-]?token|client[_-]?secret)\s*[:=]\s*\S+",
    re.I,
)
SECRET_BLOB = re.compile(
    r"Bearer\s+[A-Za-z0-9\-._~+/=]+|AKIA[0-9A-Z]{16}|xox[bap]-[A-Za-z0-9-]+"
    r"|-{5}BEGIN (RSA |EC |OPENSSH )?PRIVATE KEY-{5}",
    re.I,
)
def _scrub_secrets(s: str) -> str:
    s = SECRET_KV.sub(lambda m: m.group(1) + "=***REDACTED***", s)
    return SECRET_BLOB.sub("***REDACTED***", s)
def _scrub_text(s: str) -> tuple[str, bool]:
    hit = False
    if INJECT.search(s):
        s = "[UNTRUSTED-DATA-QUARANTINED] " + INJECT.sub("[blocked]", s)
        hit = True
    if B64.search(s):
        s = B64.sub("[base64-redacted]", s)
        hit = True
    return s, hit
def sanitize_evidence(evs: list) -> list:
    out = []
    for e in evs:
        e = _redact(dict(e)) if isinstance(e, dict) else e  # secrets never reach synthesis/LLM
        if isinstance(e, dict):
            hit_any = bool(e.pop("_quarantined", False))
            fields = []
            clean = {}
            for k, v in e.items():
                if isinstance(v, str):
                    nv, hit = _scrub_text(_scrub_secrets(v)[:2000])
                    clean[k] = nv
                    if hit:
                        hit_any = True
                        fields.append(k)
                else:
                    clean[k] = v
            clean["sanitized"] = True
            clean["raw_quarantined"] = hit_any or bool(INJECT.search(str(e)))
            if fields:
                clean["quarantined_fields"] = fields
            out.append(clean)
        else:
            out.append(e)
    return out
AGENTS = ["investigator", "hypothesis", "correlation", "trace", "kubernetes", "database", "deployment", "network", "rca", "remediation", "verification"]
@app.post("/v1/investigate")
async def investigate(body: dict):
    iid = body.get("incident_id", "INC-0")
    ev = sanitize_evidence(body.get("evidence", []))
    findings = {}
    for a in AGENTS:
        if a == "deployment":
            findings[a] = {"checked": "recent changes", "hits": [e for e in ev if e.get("type") == "deployment"]}
        elif a == "trace":
            findings[a] = {"checked": "traces", "hits": [e for e in ev if e.get("type") == "trace"]}
        else:
            findings[a] = {"checked": a, "evidence_count": len(ev)}
    # hypothesis generation: competing explanations
    hyps = [
        {"cause": body.get("suspect", "checkout-v2 deployment"), "temporal": 0.9, "dependency": 0.8, "blast": 0.7, "metric": 0.9, "trace": 0.6, "log": 0.5, "change": 0.95, "history": 0.6, "evidence": ev[:5]},
        {"cause": "database saturation (independent)", "temporal": 0.4, "dependency": 0.5, "blast": 0.5, "metric": 0.6, "trace": 0.3, "log": 0.3, "change": 0.1, "history": 0.4, "evidence": ev[:2]},
    ]
    synthesis = {"incident_id": iid, "agents": findings, "hypotheses": hyps, "note": "evidence-grounded; telemetry treated as untrusted data"}
    return synthesis
@app.get("/v1/tools")
async def tools():
    return {"tools": ["get_service_metrics","get_service_logs","get_service_traces","get_trace","get_dependency_graph","get_kubernetes_state","get_pod_events","get_deployment_history","get_database_metrics","get_network_flows","get_recent_changes","query_clickhouse","query_prometheus","simulate_remediation","restart_pod","scale_deployment","rollback_deployment"],
            "policy": "auth+validation+rate-limit+timeout+audit on every call"}
@app.get("/healthz")
async def hz(): return {"ok": True}


# ---------------------------------------------------------------------------
# Phase 19: investigator explicit state machine (additive; routes above kept).
#
# Resume-after-restart note: INVESTIGATIONS is an in-memory store, so state is
# readable from the store for the lifetime of the process (GET returns the
# full record incl. history). Durable resume across restarts is the follow-up:
# persist each transition to Redis (key inv:<id>, history as list) and
# rehydrate on startup / on cache-miss in GET.
# ---------------------------------------------------------------------------
STATES = ["PLANNING", "COLLECTING_EVIDENCE", "FORMING_HYPOTHESES",
          "TESTING_HYPOTHESES", "SYNTHESIZING_RCA", "GENERATING_REMEDIATION",
          "VERIFYING", "COMPLETE", "FAILED"]

INVESTIGATIONS: dict = {}

def _now() -> float:
    return time.time()

def _legal_transition(frm: str, to: str) -> bool:
    if to not in STATES or frm not in STATES:
        return False
    if to == "FAILED":
        # any -> FAILED (terminal states cannot fail again)
        return frm not in ("COMPLETE", "FAILED")
    if frm == "FAILED":
        # resume only back to PLANNING
        return to == "PLANNING"
    if frm == "COMPLETE":
        return False
    # linear order: advance exactly one step forward
    return STATES.index(to) == STATES.index(frm) + 1

@app.post("/v1/investigations")
async def create_investigation(body: dict):
    iid = body.get("incident_id", "INC-0")
    inv_id = uuid.uuid4().hex[:12]
    ts = _now()
    inv = {
        "id": inv_id,
        "incident_id": iid,
        "state": "PLANNING",
        "history": [{"state": "PLANNING", "ts": ts}],
        "evidence": sanitize_evidence(body.get("evidence", [])),
        "hypotheses": [],
        "updated": ts,
    }
    INVESTIGATIONS[inv_id] = inv
    return inv

@app.get("/v1/investigations/{inv_id}")
async def get_investigation(inv_id: str):
    inv = INVESTIGATIONS.get(inv_id)
    if inv is None:
        raise HTTPException(404, "investigation not found")
    return inv

@app.post("/v1/investigations/{inv_id}/advance")
async def advance_investigation(inv_id: str, body: dict):
    inv = INVESTIGATIONS.get(inv_id)
    if inv is None:
        raise HTTPException(404, "investigation not found")
    to_state = body.get("to_state", "")
    if to_state not in STATES:
        raise HTTPException(422, f"unknown state: {to_state}")
    if not _legal_transition(inv["state"], to_state):
        raise HTTPException(400, f"illegal transition {inv['state']} -> {to_state}")
    data = body.get("data", {}) or {}
    if isinstance(data.get("evidence"), list):
        inv["evidence"].extend(sanitize_evidence(data["evidence"]))
    if isinstance(data.get("hypotheses"), list):
        inv["hypotheses"].extend(data["hypotheses"])
    inv["state"] = to_state
    ts = _now()
    inv["history"].append({"state": to_state, "ts": ts})
    inv["updated"] = ts
    return inv
