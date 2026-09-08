"""Public API for the Phase 5 Kafka hardening library."""
from .client import (
    DEFAULT_MAX_ATTEMPTS,
    DLQ_TOPIC,
    KafkaSettings,
    ResilientConsumer,
    compute_backoff,
    kafka_consumer_lag,
    kafka_dlq_count,
    kafka_publish_errors,
    kafka_publish_latency,
    kafka_retry_count,
    make_producer,
    publish,
    retry_topic,
    structured_error,
)

__all__ = [
    "DEFAULT_MAX_ATTEMPTS",
    "DLQ_TOPIC",
    "KafkaSettings",
    "ResilientConsumer",
    "compute_backoff",
    "kafka_consumer_lag",
    "kafka_dlq_count",
    "kafka_publish_errors",
    "kafka_publish_latency",
    "kafka_retry_count",
    "make_producer",
    "publish",
    "retry_topic",
    "structured_error",
]
