# Sharded Ingestion Design (Phase 7)

Companion to the Phase 6+8 implementation in `libs/loadshed/priorities.py`
and the stress engine in `tests/load/stress.py`. All names below refer to
real modules/functions.

## 1. Partition-aware routing

`route(event, n_partitions)` hashes `tenant_id + service_id` (plus
`trace_id` when present) with SHA-256 mod `n`. Properties:

- Stable across processes (hashlib, never `hash()`).
- One tenant's events stay ordered per partition; each trace lands on a
  single partition for cheap span joins.
- Kafka mapping: one topic per signal (`telemetry.logs.raw`,
  `telemetry.metrics.raw`, `telemetry.traces.raw`, …), key = the same
  `tenant|service[|trace]` string, `N` partitions each.

## 2. Tenant/service-aware partitioning

Key order is `tenant_id → service_id → trace_id`: co-locates a tenant for
per-tenant backpressure while `trace_id` fans hot tenants out. Missing ids
degrade to `""` (never crash); cardinality bombs belong in `stress.py`
`--payload high-cardinality` runs, not in the key (keys stay bounded).

## 3. Consumer parallelism math

Per partition, single-threaded target `C` eps. Required partitions:

    N = ceil(target_eps / C) + 1 spare

Consumers scale in whole-partition steps (one owner per partition).
`stress.py --rate {1k,10k,50k,100k,250k,500k,1M}` validates each step;
`actual_rate` must stay ≥ `target_rate` with `p99_latency_ms` in budget
before adding load, not partitions.

## 4. Bounded buffering

Each consumer holds a bounded in-memory queue (cap ~ `capacity_per_sec`
events, mirroring `LoadShedder(capacity_per_sec)` windows). Full queue ⇒
apply `decide()`, never block the poll loop: `queue_depth` is the
`snapshot()["queue_depth"]` gauge and the primary autoscale signal.

## 5. Backpressure

Signal chain: `queue_depth` ↑ → shed low priorities first → if still
growing, pause partition fetch / slow producers. `decide(event, now)`
takes explicit `now` so replays and tests reproduce window behavior
exactly; production passes `time.monotonic()` (default when omitted).

## 6. Load shedding

`classify(event)` → P0..P4; `LoadShedder.decide()` returns
`(keep|sample|drop, reason)`:

| class | content | over-capacity policy |
|---|---|---|
| P0 | incident/critical | always keep |
| P1 | errors, status ≥ 500 | always keep |
| P2 | traces/spans | keep w.p. `sample_p2` (default 0.5) |
| P3 | normal logs/metrics | keep w.p. `sample_p3` (default 0.1) |
| P4 | debug | always drop |

`snapshot()` exports `kept_total / sampled_total / dropped_total /
drop_reasons / queue_depth` — wire each straight to Prometheus counters.

## 7. Adaptive partitioning for hot tenants

`hot_partition_report(counts)` flags partitions > 2× mean. Run it over
per-partition counts each window (see `--shape hot-partition` in
`stress.py` for a fixture); on flag: split the hot tenant's keyspace
(salt `trace_id` into the key), raise `N`, or pin the tenant to a
dedicated partition. Re-run `stress.py --shape hot-partition` to verify
the flag clears.
