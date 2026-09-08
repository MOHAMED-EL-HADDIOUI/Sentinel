# API (all under /v1, JWT bearer, tenant-isolated, x-request-id)

Auth: POST /v1/auth/token {sub, tenant, roles} · GET /healthz /readyz /metrics
Telemetry: POST /v1/telemetry/logs
Incidents: GET/POST /v1/incidents, GET /v1/incidents/{id} · GET /v1/anomalies /v1/audit /v1/slos
Graph: GET /v1/topology (static) · GET /v1/graph (proxied topology service)
AI: POST /v1/detect (anomaly) · POST /v1/rca/analyze · POST /v1/investigate
Remediation: POST /v1/remediations/simulate|propose, POST /v1/remediations/execute/{pid}
Policy/notify: POST /v1/notify/send · POST /v1/query/clickhouse (SELECT-only + tenant_id mandatory)
Realtime: GET /v1/stream (SSE).

Proxies inject tenant_id, enforce RBAC (read/investigate/approve/execute),
audit every call, map downstream failure to 502. Errors: {code, message, request_id, details}.
