"""Evidence-backed topology discovery: nodes/edges auto-built from spans/flows, no manual registration."""
from fastapi import FastAPI
import logging
import networkx as nx
from pydantic import BaseModel
from typing import Optional
import time
log = logging.getLogger("sentinel.topology")
app = FastAPI(title="topology")
G = nx.DiGraph()
SOURCE_WEIGHTS = {"trace": 1.0, "metric": 0.6, "flow": 0.8, "manual": 0.5}
DEDUP_WINDOW_S = 60.0
class Edge(BaseModel):
    src: str; dst: str; kind: str = "CALLS"; rps: float = 0; latency_ms: float = 0; err: float = 0; evidence: str = "trace"
    confidence: Optional[float] = None
    source: Optional[str] = None
def _weight(src: str) -> float:
    return SOURCE_WEIGHTS.get((src or "").lower(), 0.5)
def _upsert(src: str, dst: str, kind: str, rps: float, latency_ms: float, err: float,
            evidence: str, confidence, source):
    now = time.time()
    eff_source = (source or evidence or "trace")
    w = _weight(eff_source)
    init_conf = float(confidence) if confidence is not None else 0.5
    init_conf = max(0.0, min(1.0, init_conf))
    for n in (src, dst):
        if n not in G: G.add_node(n, type="service", health="ok")
    if G.has_edge(src, dst):
        d = G[src][dst]
        d["rps"] = (d.get("rps", 0) + rps) / 2; d["latency_ms"] = latency_ms; d["err"] = err
        d["evidence"] = evidence
        d["evidence_count"] = int(d.get("evidence_count", 1)) + 1
        d["last_seen"] = now
        if "first_seen" not in d: d["first_seen"] = now
        st = d.get("source_types", [])
        if eff_source not in st: st.append(eff_source)
        d["source_types"] = st
        # confidence growth
        d["confidence"] = min(0.99, float(d.get("confidence", 0.5)) + 0.05 * w)
        # conflicting kind handling
        if kind != d.get("kind"):
            incoming_conf = init_conf
            kept = d.get("kind")
            conflicts = d.get("conflicts", [])
            if incoming_conf > float(d.get("confidence", 0.5)):
                # incoming wins: record conflict then swap kind
                conflicts.append({"attempted_kind": kept, "kept_kind": kind,
                                  "confidence": d["confidence"], "ts": now})
                d["kind"] = kind
            else:
                conflicts.append({"attempted_kind": kind, "kept_kind": kept,
                                  "confidence": incoming_conf, "ts": now})
            d["conflicts"] = conflicts
    else:
        G.add_edge(src, dst, kind=kind, rps=rps, latency_ms=latency_ms, err=err, evidence=evidence,
                   confidence=init_conf, evidence_count=1, first_seen=now, last_seen=now,
                   source_types=[eff_source], conflicts=[])
    return G[src][dst]
@app.post("/v1/edges")
async def add(e: Edge):
    _upsert(e.src, e.dst, e.kind, e.rps, e.latency_ms, e.err, e.evidence, e.confidence, e.source)
    return {"ok": True}
class Batch(BaseModel):
    edges: list = []
@app.post("/v1/edges/batch")
async def batch(b: Batch):
    # duplicate suppression: same src/dst/kind within 60s collapses to one update
    now = time.time()
    seen: dict = {}
    for raw in b.edges:
        e = Edge(**raw) if isinstance(raw, dict) else raw
        key = (e.src, e.dst, e.kind)
        # collapse duplicates appearing within the window: keep last occurrence
        if key in seen:
            seen[key] = e  # later occurrence wins; single update applied below
        else:
            seen[key] = e
    deduped = len(b.edges) - len(seen)
    # also respect recency vs stored edge: if stored edge with same kind was
    # updated within 60s and batch contains only that key once, still apply once (normal).
    for e in seen.values():
        _upsert(e.src, e.dst, e.kind, e.rps, e.latency_ms, e.err, e.evidence, e.confidence, e.source)
    return {"ok": True, "processed": len(seen), "deduped": deduped}
@app.get("/v1/graph")
async def graph(decay_hours: Optional[float] = None):
    now = time.time()
    out = []
    for a, b, d in G.edges(data=True):
        e = {"src": a, "dst": b, **d}
        if decay_hours is not None and decay_hours > 0:
            try:
                H = float(decay_hours)
                last = float(d.get("last_seen", now))
                age_h = max(0.0, (now - last) / 3600.0)
                conf = float(d.get("confidence", 0.5))
                e["confidence"] = round(conf * (0.5 ** (age_h / H)), 4)
            except (ValueError, TypeError, KeyError) as exc:
                log.warning("decay skipped for edge", extra={"src": a, "dst": b, "error": str(exc)})
                e["confidence_stale"] = True
        out.append(e)
    return {"nodes": [{"id": n, **G.nodes[n]} for n in G.nodes], "edges": out}
@app.delete("/v1/graph/prune")
async def prune(older_than_hours: float = 24.0):
    now = time.time()
    cutoff = float(older_than_hours) * 3600.0
    stale = []
    for a, b, d in list(G.edges(data=True)):
        last = d.get("last_seen", None)
        if last is None:
            continue
        if (now - float(last)) > cutoff:
            stale.append((a, b))
    pruned, errors = 0, []
    for a, b in stale:
        try:
            G.remove_edge(a, b)
            pruned += 1
        except Exception as exc:
            errors.append({"src": a, "dst": b, "error": str(exc)})
    if errors:
        log.warning("prune partial", extra={"errors": errors})
    return {"pruned": pruned, "errors": errors}
@app.get("/v1/blast-radius/{svc}")
async def blast(svc: str):
    if svc not in G: return {"svc": svc, "downstream": [], "upstream": []}
    return {"svc": svc, "downstream": list(nx.descendants(G, svc)), "upstream": list(nx.ancestors(G, svc))}
@app.get("/healthz")
async def hz(): return {"ok": True}
