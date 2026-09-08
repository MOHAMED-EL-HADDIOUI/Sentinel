# Redis outage

## Symptoms
- Rate-limit/cache misses; session flaps; elevated PG load.

## Diagnosis
```bash
kubectl -n sentinel-prod get pods -l app=redis
redis-cli -h redis ping
redis-cli -h redis info replication
kubectl -n sentinel-prod logs statefulset/redis --tail=200
```

## Mitigation
1. Fail over to replica; restart master if split-brain safe.
2. Temporarily raise cache TTLs / disable hot-path caching guards.
3. Restore from RDB snapshot if data loss.

## Escalation
- Page cache on-call if failover loops or memory OOM persists.
