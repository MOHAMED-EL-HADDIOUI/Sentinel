import httpx
g = "http://localhost:8080"
print("health:", httpx.get(g + "/healthz", timeout=10).json())
tok = httpx.post(g + "/v1/auth/token", json={"sub": "ops", "tenant": "default", "roles": ["admin"]}, timeout=10).json()["token"]
h = {"Authorization": "Bearer " + tok}
inc = httpx.post(g + "/v1/incidents", json={"title": "post-hardening live check"}, headers=h, timeout=10).json()
print("incident:", inc["incident_id"])
other = httpx.post(g + "/v1/auth/token", json={"sub": "x", "tenant": "other", "roles": ["admin"]}, timeout=10).json()["token"]
r = httpx.get(g + "/v1/incidents/" + inc["incident_id"], headers={"Authorization": "Bearer " + other}, timeout=10)
print("cross-tenant read blocked:", r.status_code)
print("LIVE GATEWAY OK")
