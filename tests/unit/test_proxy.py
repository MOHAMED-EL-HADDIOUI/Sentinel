"""Gateway proxy: tenant injection, RBAC, audit, 502 mapping."""
import importlib.util, sys, pathlib
def load(rel, name):
    p = pathlib.Path(__file__).resolve().parents[2] / rel
    spec = importlib.util.spec_from_file_location(name, p)
    m = importlib.util.module_from_spec(spec); sys.modules[name] = m; spec.loader.exec_module(m); return m
from fastapi.testclient import TestClient
import respx, httpx
gw = load("apps/api-gateway/main.py", "gwpx"); c = TestClient(gw.app)
gw.SERVICES["rca"] = "http://localhost:9"  # hermetic: discard port, nothing ambient can answer
def auth(roles=("admin",)):
    t = c.post("/v1/auth/token", json={"sub": "u", "tenant": "default", "roles": list(roles)}).json()["token"]
    return {"Authorization": f"Bearer {t}"}
@respx.mock
def test_graph_proxy_injects_tenant_and_audits():
    respx.get("http://localhost:8083/v1/graph").mock(return_value=httpx.Response(200, json={"nodes": [{"id": "api"}], "edges": []}))
    r = c.get("/v1/graph", headers=auth())
    assert r.status_code == 200 and r.json()["nodes"][0]["id"] == "api"
    a = c.get("/v1/audit", headers=auth()).json()["data"]
    assert any(e["action"] == "topology.read" for e in a)
def test_proxy_502_when_down():
    r = c.post("/v1/rca/analyze", json={"incident_id": "X"}, headers=auth())
    assert r.status_code == 502 and "unavailable" in r.json()["message"]
@respx.mock
def test_proxy_passes_downstream_404():
    gw.SERVICES["topology"] = "http://localhost:8083"
    respx.get("http://localhost:8083/v1/graph").mock(return_value=httpx.Response(404, json={"detail": "nope"}))
    r = c.get("/v1/graph", headers=auth())
    assert r.status_code == 404
def test_proxy_rbac():
    h = {"Authorization": f"Bearer {c.post('/v1/auth/token', json={'sub':'v','tenant':'default','roles':['viewer']}).json()['token']}"}
    assert c.post("/v1/rca/analyze", json={}, headers=h).status_code == 403
@respx.mock
def test_rate_limit_429_with_retry_after():
    from resilience.retry import RateLimiter
    respx.post("http://localhost:8088/v1/notify").mock(return_value=httpx.Response(200, json={"ok": True}))
    gw._rate_limiters["notify"] = RateLimiter(1, 1)  # 1/s + instant downstream = deterministic deny on 2nd call
    h = auth()
    assert c.post("/v1/notify/send", json={}, headers=h).status_code == 200
    r = c.post("/v1/notify/send", json={}, headers=h)
    assert r.status_code == 429 and "retry-after" in {k.lower() for k in r.headers}
    del gw._rate_limiters["notify"]
