# Demo environment (Phase 41)

Self-contained 3-tier `frontend -> api -> checkout` chain plus postgres,
for driving Sentinel incident demos without the full platform.

## Layout

- `docker-compose.demo.yml` — demo stack (host ports 9101-9103, postgres 5433)
- `services/frontend.py`, `services/api.py`, `services/checkout.py` — stdlib-only
  `http.server` services; no third-party deps
- `inject_cpu_spike.sh` / `inject_bad_deploy.sh` — fault injection via env + recreate

## Quickstart

```bash
docker compose -f examples/demo-environment/docker-compose.demo.yml up -d --build
curl localhost:9101/healthz; curl localhost:9102/healthz; curl localhost:9103/healthz
curl localhost:9101/checkout   # fans out frontend -> api -> checkout
docker compose -f examples/demo-environment/docker-compose.demo.yml down
```

## Endpoints (each service)

- `GET /healthz` → `{"ok": true, "service": "<name>"}`
- `GET|POST /checkout` → sleeps `LATENCY_MS`, then HTTP 500 with
  probability `ERROR_RATE`, else HTTP 200 chaining downstream.
  Every response carries `counters: {total, ok, errors}`.
- `GET /metrics` → raw counters.

## Fault knobs

Per-service env (recreate to apply): `CHECKOUT_LATENCY_MS`,
`CHECKOUT_ERROR_RATE`, `API_LATENCY_MS`, `API_ERROR_RATE`,
`FRONTEND_LATENCY_MS`, `FRONTEND_ERROR_RATE`
(fallbacks: `LATENCY_MS`, `ERROR_RATE`; defaults `50` / `0.0`).

```bash
examples/demo-environment/inject_cpu_spike.sh    # checkout +1500ms latency
examples/demo-environment/inject_bad_deploy.sh   # checkout 50% 500s + 800ms
# recover:
CHECKOUT_LATENCY_MS=50 CHECKOUT_ERROR_RATE=0.0 \
  docker compose -f examples/demo-environment/docker-compose.demo.yml up -d checkout
```

## Full incident demo

`make demo` boots the main Sentinel stack and runs
`scripts/demo_incident.py` (detect → correlate → incident → topology →
RCA → remediation → incident URL). `make demo-down` stops everything.
