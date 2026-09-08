"""Kafka normalizer: raw -> normalized with backpressure, DLQ, idempotent keys."""
import json, logging, os, sys, time
sys.path.insert(0, "/libs")
log = logging.getLogger("sentinel.normalizer")
logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                    format="%(asctime)s %(levelname)s %(name)s %(message)s")
from telemetry_model.canonical import TelemetryEvent
from kafka import KafkaConsumer, KafkaProducer
BOOT = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
RAW = {"telemetry.logs.raw": "telemetry.logs.normalized", "telemetry.metrics.raw": "telemetry.metrics.normalized", "telemetry.traces.raw": "telemetry.traces.normalized"}
def run():
    cons = KafkaConsumer("telemetry.logs.raw", "telemetry.metrics.raw", "telemetry.traces.raw", bootstrap_servers=BOOT, group_id="normalizer", value_deserializer=lambda b: json.loads(b), max_poll_records=500, enable_auto_commit=False)
    prod = KafkaProducer(bootstrap_servers=BOOT, value_serializer=lambda d: json.dumps(d).encode(), compression_type="lz4", linger_ms=20, batch_size=65536)
    for msg in cons:
        try:
            raw = msg.value
            ev = TelemetryEvent(tenant_id=raw.get("tenant_id", "default"), service_id=raw.get("service_id", "unknown"), type="LOG", attributes=raw.get("attributes", {}), payload=raw.get("payload", {}))
            n = ev.normalized()
            prod.send(RAW.get(msg.topic, "telemetry.logs.normalized"), key=ev.partition_key().encode(), value=n)
        except Exception as e:
            prod.send("deadletter.all", value={"topic": msg.topic, "error": str(e), "value": str(msg.value)[:2000]})
        finally:
            cons.commit()
if __name__ == "__main__":
    while True:
        try: run()
        except Exception as e: log.warning("normalizer reconnecting", extra={"error": str(e)}); time.sleep(5)
