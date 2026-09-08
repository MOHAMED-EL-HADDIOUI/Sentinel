# Disaster recovery

## Symptoms
- Region/cluster loss; data-plane unrecoverable in place.

## Diagnosis
```bash
kubectl get nodes
kubectl -n sentinel-prod get pods
# confirm backup availability: pgBackRest, ClickHouse S3, eval artifacts
```

## Mitigation
1. Follow `docs/disaster-recovery.md`: restore PG (PITR), ClickHouse (S3),
   re-apply Kafka manifests, re-sync eval artifacts.
2. Cut traffic to DR cluster; verify with verification queries.
3. See `rollback.md` if DR deploy regresses.

## Escalation
- Declare major incident; engage all service owners + leadership.
