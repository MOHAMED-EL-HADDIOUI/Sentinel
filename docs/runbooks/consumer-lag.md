# Consumer lag

## Symptoms
- KEDA lag triggers firing; dashboards delayed; DLQ growing.

## Diagnosis
```bash
kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups
kubectl -n sentinel-prod get scaledobjects.keda.sh
kafkacat -b kafka:9092 -L
```

## Mitigation
1. Scale the lagging consumer group (KEDA max bump).
2. Skip poison pills to `deadletter.all`; fix and replay.
3. Add partitions only as last resort (key-ordering impact).

## Escalation
- Page owning service team if lag > threshold for >30 min.
