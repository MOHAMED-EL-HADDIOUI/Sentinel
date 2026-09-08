# Sentinel — Final Production Readiness (Next Phase complete)

Labels per no-mock policy: LIVE VERIFIED | INTEGRATION VERIFIED | MOCK VERIFIED
| ENVIRONMENT BLOCKED | NOT TESTED. Measured numbers only; targets are config, not guarantees.

## Executive Summary
Sentinel is a production-structured AIOps platform: OTLP/Rust ingest -> Kafka ->
detection/topology -> correlation -> incident -> deterministic RCA + counterfactuals ->
specialized AI agents (explicit FSM) -> remediation FSM + blast radius -> policy ->
approval-gated execution -> verification -> postmortem/learning. 143 unit tests,
chaos + acceptance + 20 golden incidents all green; live Docker stack verified.

## Capability matrix
| Capability | Status | Evidence | Remaining external dependency |
|---|---|---|---|
| Ingestion (Rust batch/gzip/429) | LIVE VERIFIED | HTTP->Kafka consumed live; cargo 2 passed | sharded multi-broker tier |
| Kafka | LIVE VERIFIED | single-broker KRaft; console+python roundtrips; idempotent producer lib, retry/DLQ, lag metrics (unit) | multi-broker, mTLS/ACLs |
| ClickHouse | LIVE VERIFIED | 12 objects live, write+read; MV self-loop bug found+fixed live | S3 backups, replicas |
| Flink | ENVIRONMENT BLOCKED | hardened job (watermarks/lateness/DLQ side output) + K8s assets; never executed | Flink cluster (Java 24 host vs Flink 1.x) |
| Kubernetes | MOCK VERIFIED | manifests validated; watcher unit-tested on fixtures; Helm v0.2.0 + KEDA + PDB/RBAC/securityContext | real cluster |
| AWS/Azure/GCP | MOCK VERIFIED | SigV4 real + registry + fakes green | credentials |
| Topology | INTEGRATION VERIFIED | confidence/decay/prune/conflicts tested; Hubble parse tested on fixtures | live Hubble relay |
| Detection | LIVE VERIFIED | 8.0σ live; 153 req/s warm (25x via model cache, measured) | GPU/online training |
| RCA | INTEGRATION VERIFIED | golden top1 0.9 / top3 1.0 / hallucination 0.0 (measured, 2 known misses kept) | LLM provider for narrative |
| AI | MOCK VERIFIED | FSM + gateway capabilities + cost ledger + budgets tested; local-extractive fallback live-tested | model endpoint + spend approval |
| Remediation | INTEGRATION VERIFIED | FSM + blast radius + rollback tested; approval gates live-tested on gateway | real K8s executors |
| Security | INTEGRATION VERIFIED | 25 tests; 4 real vulns found AND fixed (IDOR, secret echo, quarantine discard, narrow sanitizer); live 403 verified | pen-test, secret manager |
| Load test | INTEGRATION VERIFIED | stress JSON output; detect 153 req/s, incidents 180 req/s in-process; gen 93k ev/s | 100k+/s sharded proof |
| Chaos | MOCK VERIFIED | 10 in-process + 4 infra templates (honestly blocked) | staging faults |

## Architecture / Services / Planes
Data plane: Rust ingest (flume 8192, batch 500/20ms, gzip, 429 shed) -> Kafka
(idempotent settings, retry topics, deadletter.all) -> normalizer (structured logs,
DLQ, offset commit) -> ClickHouse (partition/ORDER BY/TTL/MV metrics_1m) + PG
(pooled, statement_timeout, indexes) + Redis (LRU, TTL keys).
Control plane: Go controllers (vet clean). AI plane: 11 agents, FSM-persisted
investigations, model gateway (ladder, breaker, ledger, budgets).

## Security
JWT (tamper/expiry/none rejected, prod fail-closed on default secret), RBAC matrix,
tenant isolation incl. incident list/read (live 403), CORS allowlist, read-only
ClickHouse guard, prompt-injection quarantine with substitution (EN+ES/FR/DE,
tool-smuggle, b64), secret scrubbing (keys + value patterns + blobs), audit trail,
per-channel notify isolation, rate limits with Retry-After, no hardcoded secrets.

## Performance (measured 2026-09-06, laptop Docker)
detect 153 req/s warm (p50 6ms) / 398ms cold refit; incidents 180 req/s;
normalize 962 ops/s; correlation 1263 alerts/s; gateway CRUD ~10.8 req/s in-process
(TestClient artifact); CH dashboard shapes ~500ms client-measured with ~450ms+
Windows host->container overhead floor (SELECT 1 = 874ms) — server cost is minor.
p95<500ms dashboard target: NOT claimed met on this host; needs keep-alive +
staging measurement.

## HA / Disaster Recovery
Compose: healthchecks + restart + CPU/mem limits (verified healthy). K8s: PDB,
HPA (+KEDA lag scalers), anti-affinity, spread, securityContext, quotas.
DR doc: RPO/RTO per store, pgBackRest/CH-S3/git-config procedures + verify queries.

## Testing / Chaos / AI eval
143 unit + chaos 10/10 + acceptance 15/15 + golden20 measured + security 25 +
contracts/compat + manifests + resilience. CI: format/lint/typecheck/unit/
integration/contract/security/build/scan/SBOM/secret/benchmark/E2E.

## Known limitations / external deps
Flink execution, K8s cluster, cloud creds, notify endpoints, 100k+ sharded tier,
LLM provider. Activation = configuration (docs/cloud-integration.md,
deploy/flink, deploy/keda, examples/demo-environment).

## Deployment guide
Local: docs/local-setup.md (verified). Prod: Helm chart + KEDA + ArgoCD +
runbooks (14) + DR doc + internal SLOs (99.9% targets + burn-rate alerts).

## Operational runbooks
docs/runbooks/: kafka/clickhouse/postgres/redis/flink/ai-provider outages,
high-load, consumer-lag, incident-explosion, false-positive-storm,
tenant-isolation, remediation-failure, rollback, disaster-recovery.
