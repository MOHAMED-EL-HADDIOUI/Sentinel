# False-positive storm

## Symptoms
- Anomaly precision collapse; benign events paged; trust erosion.

## Diagnosis
```bash
kubectl -n sentinel-prod logs deploy/anomaly-engine --tail=200
# compare recent eval precision/recall reports in S3 eval artifacts
```

## Mitigation
1. Raise detection thresholds / enable shadow mode for noisy detectors.
2. Roll back bad model/threshold change (see `rollback.md`).
3. Suppress affected rules; notify stakeholders.

## Escalation
- Page ML on-call if precision below SLO for >1 h.
