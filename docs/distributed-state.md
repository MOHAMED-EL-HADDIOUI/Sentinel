# Distributed State Review (Phase 4)

Rule: authoritative state lives in Postgres/ClickHouse/Kafka. Memory/Redis hold
cache/derived state with explicit TTL + rebuild path. Container filesystems hold nothing.

| State | Source of truth | Cache | TTL/fallback | Failure mode |
|---|---|---|---|---|
| incidents, audit, approvals, policies, tenants | Postgres | none (read-through) | statement_timeout 10s; gateway 502 | PG down -> writes fail loudly, reads 502 (no silent loss) |
| telemetry, anomalies, spans, AI investigations archive | ClickHouse (TTL 90/180d) | none | MV metrics_1m pre-aggregates | CH down -> buffer in Kafka, replay on recovery |
| raw/normalized streams, retry/deadletter topics | Kafka (retention per topic) | — | idempotent consumers, DLQ deadletter.all | broker down -> producers backpressure/429 |
| topology graph | ClickHouse network_flows + spans (rebuild) | service memory + Redis sentinel:topo (TTL 300s) | rebuild from flows on miss | loss = rediscovery delay only |
| correlation windows | Kafka (replayable) | service memory 15-min window | restart replays recent window | duplicate alerts possible -> dedup by fingerprint |
| ISO model cache | retrainable from history | memory 60s | refit on miss | slower cold detect (~400ms) |
| AI budgets/ledger, rate buckets, notify ledger | Redis sentinel:budget:* / sentinel:notify:* (TTL 24h) | memory fallback | memory when Redis down (degrade, documented) | Redis loss resets daily budgets (bounded over-spend) |
| remediation plans | Postgres approvals + audit (authoritative) | memory PLANS | rehydrate on start | restart loses in-flight EXECUTING -> reconciler marks UNKNOWN, requires re-approval |
| JWT/auth | stateless JWT (secret) | none | rotation via env | secret leak -> rotate, 15-min exp recommended |

Unbounded in-memory structures flagged (perf report Ph32): GROUPS, INVESTIGATIONS,
LEDGER, BUDGETS, PLANS, DELIVERIES, INCIDENTS, AUDIT, _ISO_CACHE, topology G.
Follow-up: spill to Redis sentinel:* with TTL (keys documented above); none may grow
without a bound in steady state — add periodic sweeps (15-min window eviction).
