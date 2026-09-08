# High load

## Symptoms
- CPU HPA maxed; p99 latency rising; queue depths growing.

## Diagnosis
```bash
kubectl -n sentinel-prod top pods
kubectl -n sentinel-prod get hpa
kubectl -n sentinel-prod get scaledobjects.keda.sh
```

## Mitigation
1. Raise `maxReplicas` temporarily; pre-scale ingest/anomaly.
2. Enable load-shedding (drop low-priority telemetry classes).
3. Throttle eval/batch jobs; defer backfills.

## Escalation
- Page platform lead if saturation persists >30 min after pre-scale.
