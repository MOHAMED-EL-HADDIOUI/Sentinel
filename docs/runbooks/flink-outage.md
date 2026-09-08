# Flink outage

## Symptoms
- `features.realtime` stale; checkpoint failures; JM/TM restarts.

## Diagnosis
```bash
kubectl -n sentinel-prod get pods -l app=flink-jobmanager
kubectl -n sentinel-prod logs deploy/flink-jobmanager --tail=200
kubectl -n sentinel-prod logs deploy/flink-taskmanager --tail=200
flink list -m flink-jobmanager:8081
```

## Mitigation
1. Resubmit from latest savepoint: `SAVEPOINT=<path> ./deploy/flink/submit.sh`.
2. Scale taskmanagers; clear backpressure by shedding low-priority windows.
3. Restore checkpoints PVC if corrupted.

## Escalation
- Page streaming on-call if no successful checkpoint in >15 min.
