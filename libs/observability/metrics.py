from prometheus_client import Counter, Histogram, Gauge
INGEST = Counter("sentinel_ingest_events_total", "ingested", ["tenant", "type"])
DROPPED = Counter("sentinel_events_dropped_total", "dropped", ["reason"])
LAT = Histogram("sentinel_processing_latency_seconds", "latency", ["stage"])
LAG = Gauge("sentinel_kafka_lag", "lag", ["topic", "group"])
RCA_LAT = Histogram("sentinel_rca_latency_seconds", "rca latency")
LLM_COST = Counter("sentinel_llm_cost_usd", "llm cost", ["tenant", "model"])
DETECTION_LAT = Histogram("sentinel_detection_latency_seconds", "detection latency")
