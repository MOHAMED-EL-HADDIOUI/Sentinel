# Tenant isolation

## Symptoms
- Cross-tenant data leak suspected; noisy-neighbor starvation.

## Diagnosis
```bash
kubectl -n sentinel-prod get networkpolicy
kubectl -n sentinel-prod logs deploy/api-gateway --tail=200 | grep -i tenant
# audit tenant-scoped queries in PG/ClickHouse
```

## Mitigation
1. Enforce NetworkPolicies; quarantine offending tenant workloads.
2. Rotate affected credentials; revoke tokens.
3. Apply per-tenant quotas/rate limits.

## Escalation
- Page security on-call immediately on suspected leak; freeze deploys.
