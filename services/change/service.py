"""ChangeEvent: git/deploy/helm/terraform/flags ingestion; prioritize post-change incidents."""
from fastapi import FastAPI
app = FastAPI()
CHANGES = []
@app.post("/v1/changes")
async def add(c: dict):
    CHANGES.append(c); return {"ok": True}
@app.get("/v1/changes/{svc}")
async def recent(svc: str): return [c for c in CHANGES if c.get("service") == svc][-20:]
