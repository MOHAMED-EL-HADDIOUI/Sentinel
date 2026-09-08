# Incident explosion

## Symptoms
- Thousands of open incidents; correlation queue backed up; paging storm.

## Diagnosis
```bash
kubectl -n sentinel-prod logs deploy/correlation-engine --tail=200
echo "SELECT status, count() FROM incidents GROUP BY status" | clickhouse-client
```

## Mitigation
1. Tighten dedup/correlation windows; bulk-close duplicates.
2. Pause noisy alert sources; raise grouping thresholds.
3. Pre-scale correlation-engine.

## Escalation
- Declare incident commander; page service owners of top noisy sources.
