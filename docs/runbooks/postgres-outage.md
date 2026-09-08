# Postgres outage

## Symptoms
- API 500s on incident endpoints; `AuthError`-free but DB connection timeouts.

## Diagnosis
```bash
kubectl -n sentinel-prod get pods -l app=postgres
kubectl -n sentinel-prod logs statefulset/postgres --tail=200
pg_isready -h postgres -p 5432
SELECT status, count(*) FROM incidents GROUP BY status;
```

## Mitigation
1. Fail over to standby; or PITR via pgBackRest (`pgbackrest restore`).
2. Re-point services to new primary; verify writes.
3. Replay any buffered incident mutations.

## Escalation
- Page DBA if failover fails or WAL gap exceeds RPO (5 min).
