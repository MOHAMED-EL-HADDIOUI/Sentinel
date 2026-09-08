# Rollback

## Symptoms
- Bad deploy: error-rate/latency regression after a release.

## Diagnosis
```bash
kubectl -n sentinel-prod rollout history deploy/api-gateway
kubectl -n sentinel-prod get pods
helm history sentinel -n sentinel-prod
```

## Mitigation
1. `kubectl -n sentinel-prod rollout undo deploy/<svc>` or
   `helm rollback sentinel <rev> -n sentinel-prod`.
2. Verify `/healthz` + `/readyz` and SLOs recover.
3. Freeze ArgoCD sync during rollback if needed.

## Escalation
- Page release captain if rollback fails or multi-service regression.
