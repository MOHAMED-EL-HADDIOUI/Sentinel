# Kafka topics — live-verified 2026-09-05

Broker: `apache/kafka:3.7.0` KRaft combined mode (see docker-compose.yml).
Verified live: topic create (12 partitions), produce (acks=all) + consume roundtrip,
via console tools AND kafka-python-ng from a compose-network client.

Topic families (see libs/telemetry-model/canonical.py KAFKA_TOPICS):

- telemetry.{logs,metrics,traces}.raw -> .normalized
- network.flows, kubernetes.events, deployment.events, cloud.events
- features.realtime | anomalies.detected | incidents.created/updated
- ai.investigations, ai.evidence, ai.actions
- remediation.proposals, remediation.executions | deadletter.all

Partition keys (deterministic): trace_id for trace-aware stages,
`tenant:cluster:service` for resource stages, `tenant:service` default.

## Known quirk (docker single-broker)

Consumer-group subscribe mode can stall on fetch in this local setup
(works reliably with explicit partition assignment; group mode is the
standard production pattern and must be re-validated in staging/K8s).
The normalizer uses group_id=normalizer + manual commit + DLQ on poison.

## Gotchas fixed during bring-up

- bitnami/kafka:3.7 no longer exists upstream -> apache/kafka:3.7.0.
- apache/kafka combined mode requires KAFKA_LISTENER_SECURITY_PROTOCOL_MAP
  + KAFKA_CONTROLLER_LISTENER_NAMES.
- Never put comma-containing values in YAML flow mappings unquoted
  (KAFKA_PROCESS_ROLES, KAFKA_LISTENERS silently truncated -> KRaft errors).
