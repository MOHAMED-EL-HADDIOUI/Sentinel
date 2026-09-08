"""Phase 5 — Kafka production hardening library (reusable, broker-optional at import).

Conventions adopted from ``libs/telemetry_model/canonical.py``:
* ``KAFKA_TOPICS`` — canonical topic names; the poison/dead-letter topic is
  ``deadletter.all`` (``DLQ_TOPIC`` here).
* ``TelemetryEvent.partition_key()`` — ``tenant_id:service_id`` keying that
  producers should pass as ``key=...`` to preserve per-tenant/service order.

No connection is made at import time: ``kafka`` is imported lazily inside the
factories so unit tests (and services that only need helpers) never need a
live broker.
"""
from __future__ import annotations

import random
import re
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional

from prometheus_client import REGISTRY, Counter, Gauge, Histogram

# --------------------------------------------------------------------------
# Topic constants (mirror libs/telemetry_model/canonical.py::KAFKA_TOPICS)
# --------------------------------------------------------------------------

DLQ_TOPIC = "deadletter.all"

#: Max handler attempts inside :meth:`ResilientConsumer.handle`
#: (1 initial try + 2 retries).
DEFAULT_MAX_ATTEMPTS = 3


# --------------------------------------------------------------------------
# Prometheus metrics (module-level, duplicate-registration safe)
# --------------------------------------------------------------------------

def _get_or_create(metric_cls, name: str, documentation: str,
                   labelnames: tuple = ()):
    """Return the registered collector, creating it on first use.

    Safe under reimport (e.g. ``importlib`` loading the same file under two
    module names): if creation raises ``ValueError`` because the timeseries
    already exists, the already-registered collector is returned.
    """
    try:
        if labelnames:
            return metric_cls(name, documentation, labelnames)
        return metric_cls(name, documentation)
    except ValueError:
        for collector in list(REGISTRY._collector_to_names):
            if getattr(collector, "_name", None) == name:
                return collector
        raise


kafka_publish_latency = _get_or_create(
    Histogram, "kafka_publish_latency",
    "Seconds spent publishing a record to Kafka (send + ack).",
    ("topic",),
)
kafka_publish_errors = _get_or_create(
    Counter, "kafka_publish_errors",
    "Failed Kafka publish attempts.",
    ("topic",),
)
kafka_retry_count = _get_or_create(
    Counter, "kafka_retry_count",
    "Consumer handler retries before success or DLQ routing.",
)
kafka_dlq_count = _get_or_create(
    Counter, "kafka_dlq_count",
    "Records routed to the dead-letter topic after exhausting retries.",
)
kafka_consumer_lag = _get_or_create(
    Gauge, "kafka_consumer_lag",
    "Consumer lag (end offset - committed offset) per topic/partition.",
    ("topic", "group"),
)


# --------------------------------------------------------------------------
# Producer settings + factory
# --------------------------------------------------------------------------

@dataclass
class KafkaSettings:
    """Production-hardened producer/consumer tuning."""

    bootstrap: str = "localhost:9092"
    acks: str = "all"
    compression: str = "lz4"
    linger_ms: int = 20
    batch_size: int = 65536
    retries: int = 5
    retry_backoff_ms: int = 100
    max_jitter_ms: int = 250
    request_timeout: int = 30  # seconds
    enable_idempotence: bool = True

    def producer_config(self) -> Dict[str, Any]:
        """Map this dataclass onto ``kafka.KafkaProducer`` kwargs."""
        config: Dict[str, Any] = {
            "bootstrap_servers": self.bootstrap,
            "acks": self.acks,
            "compression_type": self.compression,
            "linger_ms": self.linger_ms,
            "batch_size": self.batch_size,
            "retries": self.retries,
            "retry_backoff_ms": self.retry_backoff_ms,
            "request_timeout_ms": self.request_timeout * 1000,
            "enable_idempotence": self.enable_idempotence,
        }
        if self.enable_idempotence:
            # Idempotent delivery requires a single in-flight request so
            # retries cannot reorder records within a partition.
            config["max_in_flight_requests_per_connection"] = 1
        return config


def make_producer(settings: Optional[KafkaSettings] = None):
    """Build a ``kafka.KafkaProducer`` from :class:`KafkaSettings`.

    ``enable_idempotence`` is passed through. Older ``kafka-python-ng``
    releases reject that config key (``AssertionError: Unrecognized
    configs``); in that case we fall back to the same config minus the
    flag while keeping ``acks=all``, ``retries`` and single in-flight
    request for equivalent ordering/durability guarantees.
    """
    from kafka import KafkaProducer  # lazy: no broker needed at import time

    settings = settings or KafkaSettings()
    config = settings.producer_config()
    try:
        return KafkaProducer(**config)
    except (AssertionError, TypeError) as exc:
        if "enable_idempotence" not in str(exc):
            raise
        fallback = {k: v for k, v in config.items()
                    if k != "enable_idempotence"}
        fallback.setdefault("max_in_flight_requests_per_connection", 1)
        return KafkaProducer(**fallback)


def publish(producer, topic: str, value: Any, key: Any = None,
            headers: Optional[list] = None, timeout: float = 30.0):
    """Publish one record, recording latency/error metrics.

    Tolerates minimal producer doubles whose ``send`` only accepts
    ``(topic, value)``.
    """
    start = time.perf_counter()
    try:
        kwargs: Dict[str, Any] = {"key": key, "value": value}
        if headers is not None:
            kwargs["headers"] = headers
        try:
            future = producer.send(topic, **kwargs)
        except TypeError:
            future = producer.send(topic, value=value)
        record = future.get(timeout=timeout) if future is not None else None
    except Exception:
        kafka_publish_errors.labels(topic=topic).inc()
        raise
    kafka_publish_latency.labels(topic=topic).observe(time.perf_counter() - start)
    return record


# --------------------------------------------------------------------------
# Retry topics + structured errors
# --------------------------------------------------------------------------

def retry_topic(topic: str, attempt: int) -> str:
    """Retry-topic name for ``attempt`` (e.g. ``retry.telemetry.logs.raw.2``)."""
    return f"retry.{topic}.{attempt}"


_NON_RETRYABLE_RE = re.compile(
    r"auth|unauthori[sz]ed|forbidden|sasl|schema|seriali[sz]|deseriali[sz]|"
    r"validation|invalid|incompatible|permission|credential|ssl|tls|certificat",
    re.IGNORECASE,
)


def structured_error(exc: BaseException, context: dict) -> dict:
    """Build a ``{error, type, context, retryable}`` dict for ``exc``.

    ``retryable`` is ``False`` for auth/schema-style (poison or permission)
    failures and for errors whose ``retriable`` attribute is explicitly
    ``False``; everything else (transient broker/network errors) is ``True``.
    """
    text = f"{type(exc).__name__}: {exc}"
    retryable = True
    if _NON_RETRYABLE_RE.search(text):
        retryable = False
    elif getattr(exc, "retriable", None) is False:
        retryable = False
    return {
        "error": str(exc) or type(exc).__name__,
        "type": type(exc).__name__,
        "context": dict(context or {}),
        "retryable": retryable,
    }


def compute_backoff(attempt: int, base_s: float, jitter_s: float) -> float:
    """Exponential backoff with uniform jitter for 1-based ``attempt``."""
    return base_s * (2 ** (attempt - 1)) + random.uniform(0, jitter_s)


# --------------------------------------------------------------------------
# Resilient consumer
# --------------------------------------------------------------------------

class ResilientConsumer:
    """Thin resilience wrapper over ``kafka.KafkaConsumer``.

    * ``poll_once`` flattens ``poll()`` output to a record list.
    * ``handle`` runs ``fn(record)`` with retry + exponential-backoff +
      jitter (``max_attempts`` tries total); on final failure the record is
      preserved onto :data:`DLQ_TOPIC` via the DLQ producer and the offset
      is committed so one poison record cannot wedge the partition.
    * ``lag`` reports ``[{topic, partition, lag}]`` via ``end_offsets``
      (with a ``metrics()``-based best-effort fallback) and refreshes the
      ``kafka_consumer_lag`` gauge.
    * ``close`` shuts down gracefully (wakeup + close, idempotent).

    Pass ``consumer=`` / ``dlq_producer=`` doubles for broker-free use; only
    when ``consumer`` is ``None`` is a real ``KafkaConsumer`` constructed
    (with ``enable_auto_commit=False`` — offsets are committed explicitly
    in :meth:`handle` for at-least-once semantics).
    """

    def __init__(
        self,
        bootstrap: str,
        topics,
        group_id: str,
        value_deserializer: Optional[Callable] = None,
        *,
        consumer=None,
        dlq_producer=None,
        settings: Optional[KafkaSettings] = None,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        auto_offset_reset: str = "earliest",
        sleep_fn: Optional[Callable[[float], None]] = None,
    ):
        self._group_id = group_id
        self._settings = settings or KafkaSettings(bootstrap=bootstrap)
        self._max_attempts = max_attempts
        self._dlq_producer = dlq_producer
        self._sleep = sleep_fn or time.sleep
        self._closed = False
        if consumer is not None:
            self._consumer = consumer
            return
        from kafka import KafkaConsumer  # lazy: no broker needed at import

        if isinstance(topics, str):
            topics = [topics]
        self._consumer = KafkaConsumer(
            *topics,
            bootstrap_servers=bootstrap,
            group_id=group_id,
            value_deserializer=value_deserializer,
            enable_auto_commit=False,
            auto_offset_reset=auto_offset_reset,
        )

    # -- polling --------------------------------------------------------

    def poll_once(self, timeout_ms: int = 1000) -> List[Any]:
        """Poll once and return a flat list of records."""
        raw = self._consumer.poll(timeout_ms=timeout_ms)
        if not raw:
            return []
        if isinstance(raw, dict):
            records: List[Any] = []
            for batch in raw.values():
                records.extend(batch)
            return records
        return list(raw)

    # -- handling with retry + DLQ --------------------------------------

    def handle(self, record: Any, fn: Callable[[Any], Any],
               producer=None) -> bool:
        """Run ``fn(record)``; ``True`` on success, ``False`` if DLQ-routed."""
        base_s = self._settings.retry_backoff_ms / 1000.0
        jitter_s = self._settings.max_jitter_ms / 1000.0
        attempt = 0
        while True:
            try:
                fn(record)
                self._commit()
                return True
            except Exception as exc:
                attempt += 1
                if attempt >= self._max_attempts:
                    kafka_dlq_count.inc()
                    self._send_to_dlq(record, exc, producer)
                    # Poison handling: commit so the partition keeps moving.
                    self._commit()
                    return False
                kafka_retry_count.inc()
                self._sleep(compute_backoff(attempt, base_s, jitter_s))

    def _send_to_dlq(self, record: Any, exc: BaseException, producer=None) -> None:
        prod = producer if producer is not None else self._dlq_producer
        if prod is None:
            return  # metric already counted; offset still committed by caller
        key = getattr(record, "key", None)
        value = getattr(record, "value", record)
        topic = getattr(record, "topic", "unknown")
        headers = [
            ("source-topic", str(topic).encode("utf-8")),
            ("error-type", type(exc).__name__.encode("utf-8")),
            ("error", str(exc)[:500].encode("utf-8", "replace")),
        ]
        try:
            prod.send(DLQ_TOPIC, key=key, value=value, headers=headers)
        except TypeError:
            prod.send(DLQ_TOPIC, value=value)  # minimal producer doubles

    def _commit(self) -> None:
        commit = getattr(self._consumer, "commit", None)
        if not callable(commit):
            return
        try:
            commit()  # best-effort; keeps poison records from wedging us
        except Exception:
            pass

    # -- lag ------------------------------------------------------------

    @staticmethod
    def _offset_of(offset) -> Optional[int]:
        if offset is None:
            return None
        if hasattr(offset, "offset"):  # OffsetAndMetadata
            return offset.offset
        try:
            return int(offset)
        except (TypeError, ValueError):
            return None

    def _committed_offset(self, tp) -> Optional[int]:
        try:
            return self._offset_of(self._consumer.committed(tp))
        except Exception:
            return None

    def _position_offset(self, tp) -> Optional[int]:
        try:
            return self._offset_of(self._consumer.position(tp))
        except Exception:
            return None

    def lag(self) -> List[Dict[str, Any]]:
        """Return ``[{topic, partition, lag}]`` and refresh the lag gauge."""
        try:
            assignment = list(self._consumer.assignment())
        except Exception:
            return self._lag_from_metrics()
        if not assignment:
            return []
        try:
            end_offsets = self._consumer.end_offsets(assignment)
        except Exception:
            return self._lag_from_metrics()
        out: List[Dict[str, Any]] = []
        for tp in assignment:
            topic = getattr(tp, "topic", "unknown")
            partition = getattr(tp, "partition", 0)
            end = (end_offsets or {}).get(tp)
            anchor = self._committed_offset(tp)
            if anchor is None:
                anchor = self._position_offset(tp)
            lag_val = 0
            if end is not None and anchor is not None:
                lag_val = max(0, end - anchor)
            out.append({"topic": topic, "partition": partition, "lag": lag_val})
            try:
                kafka_consumer_lag.labels(topic=topic,
                                          group=self._group_id).set(lag_val)
            except Exception:
                pass
        return out

    def _lag_from_metrics(self) -> List[Dict[str, Any]]:
        """Best-effort lag extraction from ``consumer.metrics()``."""
        try:
            metrics = self._consumer.metrics() or {}
        except Exception:
            return []
        out: List[Dict[str, Any]] = []
        for group, values in metrics.items():
            if not isinstance(values, dict):
                continue
            for name, val in values.items():
                if "lag" in name and isinstance(val, (int, float)):
                    out.append({"topic": str(group), "partition": -1,
                                "lag": val})
        return out

    # -- shutdown -------------------------------------------------------

    def close(self) -> None:
        """Graceful shutdown: wakeup + close (idempotent)."""
        if self._closed:
            return
        self._closed = True
        wakeup = getattr(self._consumer, "wakeup", None)
        if callable(wakeup):
            try:
                wakeup()
            except Exception:
                pass
        close = getattr(self._consumer, "close", None)
        if callable(close):
            try:
                close()
            except Exception:
                pass


__all__ = [
    "DLQ_TOPIC",
    "DEFAULT_MAX_ATTEMPTS",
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
