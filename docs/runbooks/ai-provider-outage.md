# AI provider outage

## Symptoms
- Model-gateway 5xx/timeouts; investigation summaries failing; cost alerts stop.

## Diagnosis
```bash
kubectl -n sentinel-prod logs deploy/model-gateway --tail=200
curl -s localhost:8087/healthz
# check provider status pages + quota dashboards
```

## Mitigation
1. Fail over to secondary provider/region via model-gateway config.
2. Degrade to template summaries; queue deep analysis.
3. Cap concurrency to avoid retry storms.

## Escalation
- Page AI platform on-call if all providers down >10 min.
