# Internal SLOs — Sentinel

> These are **targets, not guarantees**. They guide alerting, capacity
> planning, and error-budget policy. No customer-facing SLA is implied;
> missing a target triggers an operational response, not a contractual remedy.

## Config

```yaml
slos:
  - name: ingestion
    target: 0.999          # 99.9% of accepted events durably ingested
    window: 30d
    metric: sentinel_ingest_rate / (sentinel_ingest_rate + sentinel_event_drop_rate)
  - name: api
    target: 0.999          # 99.9% of API requests succeed (non-5xx)
    window: 30d
    metric: 1 - (sentinel_error_rate{route=~".+",code=~"5.."} / api_requests_total)
  - name: incident_processing
    target: 0.999          # 99.9% of incidents processed within latency objective
    window: 30d
    metric: histogram_quantile on sentinel_incident_latency
  - name: stream
    target: 0.999          # 99.9% stream-delivery success (no gap / no drop)
    window: 30d
    metric: 1 - (sentinel_event_drop_rate{reason="stream_gap"} / stream_events_total)
```

All four objectives use a **30-day rolling window** at **99.9%**.

## Error budget

For an SLO with target `S` over measurement window `W`:

```
error_budget = 1 - S                       # e.g. 0.001 for 99.9%
allowed_bad_events = total_events * (1 - S)
budget_consumed = bad_events / allowed_bad_events
```

- `budget_consumed < 1`: within budget.
- `budget_consumed >= 1`: budget exhausted → freeze non-urgent deploys,
  prioritize reliability work until the 30d window recovers.

Example: 99.9% over 30 days ≈ **43m 12s** of full-outage equivalent
(`0.001 * 30 * 24 * 60` minutes).

## Burn-rate alerts

Burn rate = `observed_error_ratio / (1 - S)`. A burn rate of `N` consumes
budget `N`x faster than sustainable.

| Alert | Burn rate | Long window | Short window | Meaning |
|-------|-----------|-------------|--------------|---------|
| Fast  | 14.4x     | 1h          | 5m           | ~2% of monthly budget in ≤1h → page immediately |
| Slow  | 6x        | 6h          | 30m          | ~5% of monthly budget in ≤6h → ticket, investigate within the day |

Rationale (standard multiwindow pattern):

- Fast-burn (14.4x, 1h long / 5m short): detects large incidents quickly
  while the short window resets on recovery to avoid flapping.
- Slow-burn (6x, 6h long / 30m short): catches gradual regressions —
  leaky retries, rising false-positive rate, slow consumer lag — before
  the monthly budget is gone.

Both alerts require the short window to confirm (no alert on stale data)
and auto-resolve when the burn rate drops below threshold.

## Notes

- Latency objectives are measured with `sentinel_api_latency`,
  `sentinel_detection_latency`, `sentinel_incident_latency`,
  `sentinel_rca_latency`, `sentinel_ai_latency`.
- Outcome objectives use `sentinel_remediation_success{result=...}`,
  `sentinel_false_positive_rate`, `sentinel_ingest_rate`,
  `sentinel_event_drop_rate{reason=...}`.
- SLO dashboards must display remaining error budget, not just
  point-in-time success ratio.
