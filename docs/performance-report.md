# Sentinel Performance Report — Phase 31 (profiling) + Phase 32 (resource audit)

Method: `scripts/profile_all.py` (stdlib + `cProfile` + `tracemalloc`, `psutil` if
present). **Read-only**: service modules imported by file path
(`importlib` + `sys.modules`, hyphen dirs are not importable), no servers started,
no existing code modified. HTTP paths exercised in-process via `TestClient`.
Run: `python scripts/profile_all.py` (stdout = JSON; ~30 s, well under 5 min).

## 1. Measured baseline (this run, Python 3.12.10, RSS 22.4 → 182.5 MB incl. sklearn/numpy/FastAPI import)

| Component | Throughput | p50 | p99 | tracemalloc peak |
|---|---|---|---|---|
| `canonical_normalize` (TelemetryEvent batch: `normalized()` + `fingerprint`) | 962.3 ops/s | 0.8122 ms | 3.9154 ms | 410.0 KB |
| `feature_percentiles` (`features()` over 1000-pt windows) | 1314.4 ops/s | 0.4268 ms | 5.7328 ms | 25.6 KB |
| `anomaly_pure` (`zscore` + `mad_score`, hist=30) | 721.7 ops/s | 1.0293 ms | 6.1942 ms | 77.5 KB |
| `anomaly_detect_e2e` (TestClient `POST /v1/detect`, 2 signals; cache warm) | 11.3 req/s | 84.440 ms | 165.845 ms | 308.3 KB |
| `anomaly_detect` cold (cache cleared → IsolationForest refit, 1 shot) | ~2.5 req/s | 398.0 ms | — | — |
| `correlation_100` (TestClient `POST /v1/correlate`, 100 alerts, GROUPS cleared) | 12.6 req/s · 1263 alerts/s | 73.953 ms | 101.704 ms | 448.2 KB |
| `gateway_incident_crud` (TestClient POST + GET one + GET list per cycle) | 3.6 cycles/s (~10.8 req/s) | 257.524 ms/cycle | 637.692 ms/cycle | 883.3 KB |

Raw JSON (abridged, top functions per component included) is the stdout of
`python scripts/profile_all.py`; top-5 `cProfile` entries are stored per component
under `top_functions`.

## 2. Bottleneck analysis (hottest functions actually measured)

- **canonical_normalize**: JSON encoding dominates — `json/encoder.py: iterencode`
  (tottime 0.1159 s / 2000 calls) and `encode`, plus `dataclasses.py: fields`.
  Cost is `asdict()` + `redact()` dict rebuild per event, not the regexes.
- **feature_percentiles**: `workers/feature-workers/worker.py:3 percentile()` —
  `sorted()` on every call (900 calls, cumtime 0.2055 s). At 0.43 ms/op this is
  fine for 1k windows; it only matters if window sizes grow 10–100×.
- **anomaly_pure**: `services/anomaly-engine/main.py:16 mad_score()` (cumtime
  1.66 s / 2000 calls) — two `np.median` passes per signal. `zscore` is cheaper
  (one `mean`+`std`).
- **anomaly_detect_e2e**: sklearn validation/`decision_function` path
  (`issparse`, chunking, `_param_validation`) + `IsolationForest.decision_function`
  per request even on cache hit. Cold refit = 398 ms vs warm p50 = 84 ms.
- **correlation_100** / **gateway_incident_crud**: in-process `cProfile` tops are
  `TestClient`/`httpx` transport (`_send_single_request`) and, for the gateway,
  JWT `_validate_claims` + HMAC `verify` (90 verifications per 30 cycles).
  App-level cost underneath is `fingerprint` (sha256, `libs/telemetry-model/canonical.py:42`)
  per alert and the per-request JWT verify. These absolute req/s numbers
  (11–13/s e2e, ~10.8/s gateway) are **TestClient in-process figures, not
  production capacity** — uvicorn + connection reuse removes most of the transport
  overhead; profile under real serving before sizing.

## 3. What was already optimized

- **IsolationForest 60 s cache** (`services/anomaly-engine/main.py:27,39–43`):
  ` _ISO_CACHE: dict = {}  # key -> {"model", "ts"}; refit at most every 60s
  (load test: 6 -> 100+ req/s)`. Prior-phase report cites 6 → 153 req/s under
  load test. This run confirms the mechanism, not the absolute figure:
  cold (refit) 398 ms vs warm p50 84 ms ≈ **4.7× per-request latency win**
  from the cache. Do not remove or "simplify" this cache.
- **Ingest backpressure** (Rust): bounded `flume` queue + semaphore shed with
  `429` instead of OOM (see §5).
- **Normalizer batching**: `max_poll_records=500`, lz4 producer batching, DLQ cap.

## 4. What NOT to optimize (intuition-free rule)

No change without a production flame showing the function on the hot path at
p99 under real traffic. Concretely, do NOT touch:

- `percentile()`'s `sorted()` (0.43 ms/op at 1k windows) — only revisit if
  production windows exceed ~100k points (then: `numpy.percentile` / t-digest).
- `redact()` regex list (`libs/telemetry-model/canonical.py:5`) — negligible in
  profile; adding "faster" matching risks redaction misses.
- JWT verify / RBAC in gateway — shows up only because TestClient re-verifies
  per call; real deployments use connection reuse and it is required for tenant
  isolation.
- `mad_score`'s double median — required for robustness; vectorize across
  signals instead if it ever matters.
- TestClient transport overhead — a harness artifact, not service code.

## 5. Before / after (applicable only where code already contains the optimization)

| Path | Before (cache defeated) | After (as-shipped) | Effect |
|---|---|---|---|
| `POST /v1/detect` (2 signals) | 398 ms (cleared `_ISO_CACHE` → refit) | p50 84 ms, 11.3 req/s | ~4.7× latency win from 60 s model cache |
| All other components | — | see §1 table | read-only phase: no code changed, so no other before/after exists |

## 6. Resource control audit (Phase 32)

Bounded first, then unbounded. All paths repo-relative.

### 6.1 Bounds (present and correct)

| Service / layer | Bound | Reference |
|---|---|---|
| ingest (Rust) queue | `QUEUE_CAP = 8192`, `flume::bounded`, semaphore of same size; `try_acquire`/`try_send` fail → `429`, counters `accepted`/`dropped` | `services/ingest/src/main.rs:16,22–26,29–36,89,92` |
| ingest batcher | `BATCH_MAX = 500`, `BATCH_WINDOW = 20 ms`, single `std::thread` batcher loop | `services/ingest/src/main.rs:17–18,43–53,69–80` |
| normalizer Kafka | `max_poll_records=500`, `enable_auto_commit=False`, per-msg `commit()`; producer `batch_size=65536`, `linger_ms=20`, lz4; DLQ value truncated `[:2000]`; crash loop sleeps 5 s | `services/normalizer/worker.py:9–10,18,20,24` |
| Redis | `--maxmemory 512mb --maxmemory-policy allkeys-lru` | `docker-compose.yml:32` |
| OTel collector | `memory_limiter: {limit_mib: 512}` before batch/kafka | `deploy/otel/collector.yaml:2,4` |
| K8s/Helm | per-service `requests`/`limits` (e.g. anomaly 200m/512Mi → 2000m/4Gi) | `deploy/helm/sentinel/values.yaml:36–134`, `deploy/k8s/base/api-gateway.yaml:4` |
| model-gateway budget | `BUDGETS` daily cap `$5.00`/tenant, `budget_ok` enforced on every capability | `services/model-gateway/main.py:5,9–12` |
| model-gateway prompt caps | evidence `[:20]`, prompt `[:4000]`, `truncate_messages` to `max_tokens*4` chars | `services/model-gateway/main.py:22–23,60–84` |
| model-gateway resilience | provider timeout 10 s + 1 retry on timeout only; breaker threshold 3, open 60 s | `services/model-gateway/main.py:44–45,114–130` |
| notification reliability | `RATE_LIMITS` (slack/teams 1/s, pagerduty 5/s, webhook 10/s), `DEDUP_WINDOW_S=300`, `MAX_ATTEMPTS=3`, `RETRY_DELAYS=[0,2,8]` | `services/notification-service/main.py:147–158` |
| correlation window | `WINDOW = 900` s temporal window resets stale groups | `services/correlation-engine/main.py:18,24` |
| gateway edges | SSE stream 5 ticks then heartbeat; incident list `pageSize: 50`; audit/anomaly reads sliced `[-100:]`; proxy timeout 30 s, error text `[:500]` | `apps/api-gateway/main.py:65,79,82,94–98,124,129` |
| remediation safety | `THRESHOLDS = {max_affected_services: 2, …}`, legal-edge state machine `STATES`/`EDGES` | `services/remediation-engine/main.py:19–38` |
| topology | `DEDUP_WINDOW_S = 60`, edge upsert merges (no dup edges) | `services/topology/main.py:10,26–30` |
| k8s/cloud clients | 10 s timeout, 3 tries (k8s); per-call `httpx.Client(timeout=10)` (cloud) — no shared pools, but bounded per-call | `services/k8s/watch.py:135,155–156`, `services/cloud/plugins.py:164–165` |
| canonical | redact truncates strings > 5000 chars | `libs/telemetry-model/canonical.py:10` |
| gateway/anomaly/correl
...[truncated 2700 chars]