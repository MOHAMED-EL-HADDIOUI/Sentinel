# Disaster recovery

## RPO / RTO

| Data | Mechanism | Backup frequency | RPO | RTO | Restore |
|---|---|---|---|---|---|
| Postgres (incidents, state) | pgBackRest to S3 | continuous WAL + daily full | 5 min | 1 h | `pgbackrest restore --stanza=main --type=time --target="..."` |
| ClickHouse (telemetry) | `BACKUP TABLE ... TO S3` | hourly partitions + daily full | 1 h | 2 h | `RESTORE TABLE ... FROM S3` |
| Kafka config | git (`deploy/kafka/`) | on every change | 0 | 30 min | re-apply manifests, recreate topics |
| Incident state (in PG) | same as Postgres | same as Postgres | 5 min | 1 h | PG PITR, then verify open incidents |
| Eval artifacts | S3 versioned bucket | on every eval run | 0 | 30 min | copy versioned objects back |

## Restore procedures

1. Postgres: provision target, `pgbackrest --stanza=main restore`,
   start PG, run verification queries, re-point services.
2. ClickHouse: provision nodes, `RESTORE` latest full + incrementals from S3,
   verify row counts per table.
3. Kafka: `kubectl apply -f deploy/kafka/`; producers buffer via local disk
   during outage; consumers resume from committed offsets (replay as needed).
4. Eval artifacts: `aws s3 sync s3://sentinel-evals/<run> ./evals/<run>` (or the
   versioned equivalent) and re-register the run.

## Verification queries

```sql
-- Postgres: recent incidents present, no stuck 'open' rows older than expected
SELECT status, count(*) FROM incidents GROUP BY status;
SELECT count(*) FROM incidents WHERE status='open' AND created_at < now() - interval '7 days';
```

```sql
-- ClickHouse: latest partition freshness per table
SELECT max(ts) FROM telemetry.logs;
SELECT max(ts) FROM telemetry.metrics;
```
