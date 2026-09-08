# Remediation failure

## Symptoms
- Remediation actions stuck/failing; rollback queue growing.

## Diagnosis
```bash
kubectl -n sentinel-prod logs deploy/remediation-engine --tail=200
docker logs remediation-engine --tail 200
```

## Mitigation
1. Pause auto-remediation; switch to manual approval mode.
2. Retry idempotent actions; roll back partial applies.
3. Disable failing action types via policy-engine flags.

## Escalation
- Page remediation owner if blast-radius risk or failures >30 min.
