"""Phase 5 Kafka client tests — no live broker required.

The module under test is loaded by file path (same pattern as the other
unit tests) and every test uses fakes/doubles: ``kafka.KafkaProducer`` is
monkeypatched, never connected.
"""
import importlib.util
import pathlib
import sys
from types import SimpleNamespace

import pytest
from prometheus_client import Counter, Gauge, Histogram

_CLIENT_PATH = (
    pathlib.Path(__file__).resolve().parents[2] / "libs" / "skafka" / "client.py"
)
_CANONICAL_PATH = (
    pathlib.Path(__file__).resolve().parents[2]
    / "libs" / "telemetry_model" / "canonical.py"
)


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


kc = _load("sentinel_kafka_client_under_test", _CLIENT_PATH)


# --------------------------------------------------------------------------
# Fakes (no broker)
# --------------------------------------------------------------------------

class FakeFuture:
    def __init__(self, fail=False):
        self._fail = fail

    def get(self, timeout=None):
        if self._fail:
            raise RuntimeError("broker rejected send")
        return SimpleNamespace(topic="t", partition=0, offset=1)


class FakeProducer:
    """Minimal KafkaProducer double recording send() calls."""

    def __init__(self, fail_on_send=0, fail_future=False):
        self.sent = []
        self.fail_on_send = fail_on_send
        self.fail_future = fail_future

    def send(self, topic, key=None, value=None, headers=None):
        if self.fail_on_send > 0:
            self.fail_on_send -= 1
            raise RuntimeError("boom")
        self.sent.append(
            {"topic": topic, "key": key, "value": value, "headers": headers}
        )
        return FakeFuture(fail=self.fail_future)


class FakeTP:
    """Hashable TopicPartition double (topic + partition)."""

    def __init__(self, topic, partition):
        self.topic = topic
        self.partition = partition

    def __repr__(self):
        return f"FakeTP({self.topic!r}, {self.partition!r})"


class FakeRecord:
    def __init__(self, topic="telemetry.logs.raw", partition=0, offset=7,
                 key=b"tenant-a:svc", value=None):
        self.topic = topic
        self.partition = partition
        self.offset = offset
        self.key = key
        self.value = {"event_id": "e-123", "payload": {"msg": "hi"}} \
            if value is None else value


class FakeConsumer:
    """Minimal KafkaConsumer double."""

    def __init__(self, batches=None, assignment=(), end=None, committed=None,
                 position=None, metrics=None):
        self._batches = list(batches or [])
        self._assignment = list(assignment)
        self._end = dict(end or {})
        self._committed = dict(committed or {})
        self._position = dict(position or {})
        self._metrics = metrics
        self.commits = 0
        self.woke = False
        self.closed = 0

    def poll(self, timeout_ms=0):
        if self._batches:
            return self._batches.pop(0)
        return {}

    def commit(self):
        self.commits += 1

    def assignment(self):
        return list(self._assignment)

    def end_offsets(self, parts):
        return {tp: self._end.get(tp, 0) for tp in parts}

    def committed(self, tp):
        return self._committed.get(tp)

    def position(self, tp):
        return self._position.get(tp, 0)

    def metrics(self):
        if self._metrics is None:
            raise RuntimeError("no metrics")
        return self._metrics

    def wakeup(self):
        self.woke = True

    def close(self, *args, **kwargs):
        self.closed += 1


def _counter_value(counter):
    return counter._value.get()


def _make_consumer(**kwargs):
    kwargs.setdefault("bootstrap", "test:9092")
    kwargs.setdefault("topics", ["telemetry.logs.raw"])
    kwargs.setdefault("group_id", "test-group")
    return kc.ResilientConsumer(**kwargs)


# --------------------------------------------------------------------------
# Retry / backoff timing: fails twice, then succeeds
# --------------------------------------------------------------------------

def test_retry_backoff_timing_success_after_two_failures():
    sleeps = []
    consumer = FakeConsumer()
    producer = FakeProducer()
    settings = kc.KafkaSettings(retry_backoff_ms=100, max_jitter_ms=0)
    rc = _make_consumer(consumer=consumer, dlq_producer=producer,
                        settings=settings, sleep_fn=sleeps.append)

    calls = []

    def flaky(record):
        calls.append(record)
        if len(calls) < 3:
            raise RuntimeError("transient")

    before_retry = _counter_value(kc.kafka_retry_count)
    before_dlq = _counter_value(kc.kafka_dlq_count)

    assert rc.handle(FakeRecord(), flaky) is True
    assert len(calls) == 3  # 1 initial + 2 retries
    # exponential backoff: 100ms, then 200ms (jitter disabled)
    assert sleeps == pytest.approx([0.1, 0.2])
    assert _counter_value(kc.kafka_retry_count) - before_retry == 2
    assert _counter_value(kc.kafka_dlq_count) - before_dlq == 0
    assert producer.sent == []  # DLQ not used on eventual success
    assert consumer.commits == 1


# --------------------------------------------------------------------------
# Poison path: always raises -> DLQ + offset commit, record preserved
# --------------------------------------------------------------------------

def test_poison_path_sends_dlq_and_commits():
    sleeps = []
    consumer = FakeConsumer()
    producer = FakeProducer()
    settings = kc.KafkaSettings(retry_backoff_ms=10, max_jitter_ms=0)
    rc = _make_consumer(consumer=consumer, dlq_producer=producer,
                        settings=settings, sleep_fn=sleeps.append)
    record = FakeRecord()

    def always_fails(rec):
        raise RuntimeError("poison")

    before_retry = _counter_value(kc.kafka_retry_count)
    before_dlq = _counter_value(kc.kafka_dlq_count)

    assert rc.handle(record, always_fails) is False
    assert len(sleeps) == 2  # 3 attempts -> 2 backoff sleeps
    assert _counter_value(kc.kafka_retry_count) - before_retry == 2
    assert _counter_value(kc.kafka_dlq_count) - before_dlq == 1

    assert len(producer.sent) == 1
    dlq = producer.sent[0]
    assert dlq["topic"] == "deadletter.all"
    assert dlq["value"] == record.value  # original record preserved
    assert dlq["key"] == record.key
    # offset committed so the poison record cannot wedge the partition
    assert consumer.commits == 1


def test_poison_path_producer_override():
    consumer = FakeConsumer()
    default_dlq = FakeProducer()
    override_dlq = FakeProducer()
    rc = _make_consumer(consumer=consumer, dlq_producer=default_dlq,
                        settings=kc.KafkaSettings(max_jitter_ms=0),
                        sleep_fn=lambda s: None)

    def always_fails(rec):
        raise ValueError("bad payload")

    assert rc.handle(FakeRecord(), always_fails, producer=override_dlq) is False
    assert default_dlq.sent == []
    assert len(override_dlq.sent) == 1
    assert override_dlq.sent[0]["topic"] == "deadletter.all"


# --------------------------------------------------------------------------
# retry_topic naming
# --------------------------------------------------------------------------

def test_retry_topic_naming():
    assert kc.retry_topic("telemetry.logs.raw", 1) == "retry.telemetry.logs.raw.1"
    assert kc.retry_topic("telemetry.logs.raw", 2) == "retry.telemetry.logs.raw.2"
    assert kc.retry_topic("incidents.created", 0) == "retry.incidents.created.0"


# --------------------------------------------------------------------------
# structured_error retryable flags
# --------------------------------------------------------------------------

def test_structured_error_retryable_flags():
    transient = kc.structured_error(RuntimeError("boom"), {"op": "handle"})
    assert transient == {"error": "boom", "type": "RuntimeError",
                         "context": {"op": "handle"}, "retryable": True}

    auth = kc.structured_error(
        Exception("SASLAuthenticationFailed: bad credentials"), {})
    assert auth["retryable"] is False
    assert auth["type"] == "Exception"

    class SchemaRegistryError(Exception):
        pass

    schema = kc.structured_error(SchemaRegistryError("incompatible schema"), {})
    assert schema["retryable"] is False

    serialization = kc.structured_error(
        ValueError("serialization of event failed"), {})
    assert serialization["retryable"] is False

    # connection-level failures stay retryable
    conn = kc.structured_error(ConnectionError("no brokers available"), {})
    assert conn["retryable"] is True


# --------------------------------------------------------------------------
# Metrics objects exist with the right label names
# --------------------------------------------------------------------------

def test_metrics_objects_exist_with_label_names():
    assert isinstance(kc.kafka_publish_latency, Histogram)
    assert isinstance(kc.kafka_publish_errors, Counter)
    assert isinstance(kc.kafka_retry_count, Counter)
    assert isinstance(kc.kafka_dlq_count, Counter)
    assert isinstance(kc.kafka_consumer_lag, Gauge)

    assert kc.kafka_publish_latency._labelnames == ("topic",)
    assert kc.kafka_publish_errors._labelnames == ("topic",)
    assert kc.kafka_consumer_lag._labelnames == ("topic", "group")
    assert kc.kafka_retry_count._name == "kafka_retry_count"
    assert kc.kafka_dlq_count._name == "kafka_dlq_count"


def test_metrics_no_duplicate_registration_on_reimport():
    again = _load("sentinel_kafka_client_reimport", _CLIENT_PATH)
    assert again.kafka_publish_latency is kc.kafka_publish_latency
    assert again.kafka_publish_errors is kc.kafka_publish_errors
    assert again.kafka_retry_count is kc.kafka_retry_count
    assert again.kafka_dlq_count is kc.kafka_dlq_count
    assert again.kafka_consumer_lag is kc.kafka_consumer_lag


def test_publish_records_latency_and_errors():
    producer = FakeProducer()
    kc.publish(producer, "telemetry.logs.raw", {"a": 1}, key=b"k")
    assert len(producer.sent) == 1
    assert producer.sent[0]["topic"] == "telemetry.logs.raw"

    bad = FakeProducer(fail_future=True)
    with pytest.raises(RuntimeError):
        kc.publish(bad, "telemetry.logs.raw", {"a": 1})


# --------------------------------------------------------------------------
# Producer settings mapping (KafkaProducer mocked — no broker)
# --------------------------------------------------------------------------

def test_producer_settings_mapping(monkeypatch):
    import kafka

    captured = {}

    class ProducerDouble:
        def __init__(self, **kwargs):
            captured.update(kwargs)

    monkeypatch.setattr(kafka, "KafkaProducer", ProducerDouble)

    settings = kc.KafkaSettings()
    assert settings.acks == "all"
    assert settings.compression == "lz4"
    assert settings.linger_ms == 20
    assert settings.batch_size == 65536
    assert settings.retries == 5
    assert settings.retry_backoff_ms == 100
    assert settings.max_jitter_ms == 250
    assert settings.request_timeout == 30
    assert settings.enable_idempotence is True

    kc.make_producer(settings)

    assert captured["enable_idempotence"] is True
    assert captured["acks"] == "all"
    assert captured["compression_type"] == "lz4"
    assert captured["retries"] == 5
    assert captured["linger_ms"] == 20
    assert captured["batch_size"] == 65536
    assert captured["retry_backoff_ms"] == 100
    assert captured["request_timeout_ms"] == 30000
    assert captured["bootstrap_servers"] == settings.bootstrap
    assert captured["max_in_flight_requests_per_connection"] == 1


def test_make_producer_idempotence_fallback(monkeypatch):
    """Old kafka-python-ng without idempotence support still builds."""
    import kafka

    calls = []

    class FlakyProducer:
        def __init__(self, **kwargs):
            calls.append(kwargs)
            if "enable_idempotence" in kwargs:
                raise AssertionError(
                    f"Unrecognized configs: {set(kwargs)}")

    monkeypatch.setattr(kafka, "KafkaProducer", FlakyProducer)
    producer = kc.make_producer(kc.KafkaSettings())
    assert isinstance(producer, FlakyProducer)
    assert len(calls) == 2
    assert "enable_idempotence" not in calls[1]
    assert calls[1]["acks"] == "all"


# --------------------------------------------------------------------------
# poll_once / lag / close (broker-free)
# --------------------------------------------------------------------------

def test_poll_once_flattens_batches():
    r1, r2 = FakeRecord(offset=1), FakeRecord(offset=2)
    tp = FakeTP("telemetry.logs.raw", 0)
    consumer = FakeConsumer(batches=[{tp: [r1, r2]}, [r1]])
    rc = _make_consumer(consumer=consumer)

    assert rc.poll_once() == [r1, r2]
    assert rc.poll_once() == [r1]  # list passthrough
    assert rc.poll_once() == []  # empty poll


def test_lag_reports_topic_partition_lag():
    tp = FakeTP("telemetry.logs.raw", 2)
    consumer = FakeConsumer(assignment=[tp], end={tp: 100}, committed={tp: 90})
    rc = _make_consumer(consumer=consumer, group_id="g-lag")

    assert rc.lag() == [{"topic": "telemetry.logs.raw", "partition": 2,
                         "lag": 10}]
    gauge = kc.kafka_consumer_lag.labels(topic="telemetry.logs.raw",
                                         group="g-lag")
    assert gauge._value.get() == 10


def test_lag_empty_assignment():
    rc = _make_consumer(consumer=FakeConsumer(assignment=[]))
    assert rc.lag() == []


def test_close_is_graceful_and_idempotent():
    consumer = FakeConsumer()
    rc = _make_consumer(consumer=consumer)
    rc.close()
    assert consumer.woke is True
    assert consumer.closed == 1
    rc.close()  # second close is a no-op
    assert consumer.closed == 1


def test_dlq_topic_matches_canonical_model():
    canonical = _load("sentinel_canonical_check", _CANONICAL_PATH)
    assert kc.DLQ_TOPIC == "deadletter.all"
    assert kc.DLQ_TOPIC in canonical.KAFKA_TOPICS
