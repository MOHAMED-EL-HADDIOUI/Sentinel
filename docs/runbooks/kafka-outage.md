# Kafka outage

## Symptoms
- Consumer lag spiking; `ingest`/`normalizer` KEDA maxed; producers failing sends.

## Diagnosis
```bash
kubectl -n sentinel-prod get pods -l app=ingest
kubectl -n sentinel-prod logs deploy/ingest --tail=200
kafkacat -b kafka:9092 -L
kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups
```

## Mitigation
1. Restart unhealthy brokers one at a time; verify ISR recovers.
2. Re-apply topics: `kubectl apply -f deploy/kafka/`.
3. Scale ingest to 0, let brokers settle, scale back.
4. Replay from committed offsets; DLQ via `deadletter.all`.

## Escalation
- Page streaming on-call if ISR < min for >15 min; declare data-loss risk.
