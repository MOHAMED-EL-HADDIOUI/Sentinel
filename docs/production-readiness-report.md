# Production Readiness Report (Phase 1 audit — 2026-09-06)

Baseline preserved: 34 pytest green, Rust/Go/Web verified, live infra up.
Labels: READY | HARDEN | MISSING | BLOCKED_BY_EXTERNAL_SYSTEM.

## Data plane
- Rust ingest (batch/gzip/backpressure/429): READY (unit + live container test green).
- Kafka single-broker KRaft: HARDEN — needs idempotent producer, retry topics, lag metrics (Phase 5).
  No auth locally: accepted for dev, mTLS/ACLs required in prod (documented).
- Normalizer: HARDEN — `print` logging, no retry-topic (Phase 5 consumer abstraction).
- Flink: BLOCKED_BY_EXTERNAL_SYSTEM (no cluster; Java 24 vs Flink 1.x). Assets: HARDEN (Phase 12).
- ClickHouse schema: READY (live). Needs query benchmarks (Phase 9), backup (Phase 37).

## Services (all FastAPI, have /healthz, lack probes/shutdown/retries)
- api-gateway: HARDEN — CORS `*`, dev JWT default, no rate limit, no retry/CB on proxies (fixed this phase: hermetic tests).
- anomaly/correlation/topology/rca/investigation/remediation/policy/notify/model: HARDEN —
  all keep authoritative state in memory (INCIDENTS, GROUPS, graph, PLANS, budgets).
  Phase 4 decision: incidents/audit/approvals -> Postgres; topology cache -> Redis w/ TTL;
  budgets/rate state -> Redis; correlation windows -> Redis or Kafka Streams later.
- notification senders: READY (live-capture tested). Needs retry/DLQ/status (Phase 26).
- model-gateway: HARDEN — budgets exist; needs CB/failover/cost ledger (Phases 20-21).

## Contract/state/correctness gaps (fixed or scheduled)
- FIXED: proxy tests depended on ambient :8084 (hermetic discard-port now).
- MISSING: versioned event contracts + compat tests (Phase 2). No producer may break consumers.
- MISSING: rate limiting 429/Retry-After (Phase 33). No circuit breakers (Phase 34).
- MISSING: structured logging + trace propagation request_id/trace_id/correlation_id (Phase 35).
- MISSING: SSE seq/heartbeat/resume (Phase 25). Remediation FSM + blast radius (Phases 23-24).
- MISSING: security suite incl. JWT tamper/expiry/IDOR/tool-escalation/secret-leak (Phase 27).
- MISSING: 20 golden incidents + acceptance flow (Phases 29/43). Chaos is code-level only (Phase 28).
- MISSING: SBOM/scan/license CI, runbooks, DR doc, demo env (Phases 37-42).

## Deploy/infra-as-code
- docker-compose: HARDEN — no healthchecks/limits/restart (fixed this phase).
- Helm: HARDEN — minimal values, missing PDB/RBAC/securityContext (Phase 13). KEDA absent (Phase 14).
- CI: HARDEN — build+test only; needs SBOM/scan/benchmark gates (Phases 38-39).

## External (cannot fix locally — config-gated, documented)
- Real Flink, K8s cluster, cloud credentials, notification endpoints, 100k+/s sharded tier:
  BLOCKED_BY_EXTERNAL_SYSTEM. Activation = configuration, no redesign (Phases 12,15,41).
