# ClickHouse outage

## Symptoms
- Query errors/timeouts; ingest write failures; dashboards empty.

## Diagnosis
```bash
kubectl -n sentinel-prod get pods -l app=clickhouse
echo "SELECT count() FROM telemetry.logs" | clickhouse-client --host clickhouse
kubectl -n sentinel-prod logs statefulset/clickhouse --tail=200
```

## Mitigation
1. Restart failed replicas; verify ZK/session health.
2. Restore latest S3 backup if data corrupted (`RESTORE TABLE ... FROM S3`).
3. Shed non-critical writes (lower retention flush) until healthy.

## Escalation
- Page storage on-call if quorum lost >15 min.
