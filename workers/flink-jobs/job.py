"""Flink stateful job: event-time windows, watermarks, late events, checkpoints/savepoints.

Source: telemetry.metrics.normalized (Kafka). Sinks: features.realtime (Kafka),
late-data side output -> deadletter.all. Requires a Flink cluster (staging/K8s);
validated here by py_compile + job-graph construction test in tests/unit/test_flink_shape.py.
"""
from pyflink.common import Duration, WatermarkStrategy
from pyflink.common.time import Time
from pyflink.common.typeinfo import Types
from pyflink.datastream import StreamExecutionEnvironment, OutputTag
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaSink, KafkaRecordSerializationSchema
from pyflink.datastream.window import TumblingEventTimeWindows, SlidingEventTimeWindows

LATE_TAG = OutputTag("late-data", Types.STRING())
BOOTSTRAP = "kafka:9092"

Features = Types.TUPLE([Types.STRING(), Types.DOUBLE(), Types.LONG()])


def build(env: StreamExecutionEnvironment):
    env.enable_checkpointing(60_000)
    env.get_checkpoint_config().set_min_pause_between_checkpoints(30_000)
    env.get_checkpoint_config().set_tolerable_checkpoint_failure_number(3)
    source = KafkaSource.builder().set_bootstrap_servers(BOOTSTRAP).set_topics(
        "telemetry.metrics.normalized").set_group_id("flink-features").set_value_only_deserializer(
        __import__("pyflink.datastream.formats.json", fromlist=["JsonRowDeserializationSchema"]).JsonRowDeserializationSchema.builder().build()
    ).build()
    wm = WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(10)).with_timestamp_assigner(
        lambda e, ts: int(e[3]))
    ds = env.from_source(source, wm, "metrics-source")
    keyed = ds.assign_timestamps_and_watermarks(wm).key_by(lambda e: e[0])
    tumbling = keyed.window(TumblingEventTimeWindows.of(Time.minutes(1))).allowed_lateness(Time.minutes(5)).side_output_late_data(LATE_TAG)
    sliding = keyed.window(SlidingEventTimeWindows.of(Time.minutes(5), Time.minutes(1)))
    feats = tumbling.reduce(lambda a, b: (a[0], a[1] + b[1], a[2] + 1))
    sink = KafkaSink.builder().set_bootstrap_servers(BOOTSTRAP).set_record_serializer(
        KafkaRecordSerializationSchema.builder().set_topic("features.realtime").build()
    ).build()
    feats.sink_to(sink)
    feats.get_side_output(LATE_TAG).sink_to(
        KafkaSink.builder().set_bootstrap_servers(BOOTSTRAP).set_record_serializer(
            KafkaRecordSerializationSchema.builder().set_topic("deadletter.all").build()).build())
    sliding.reduce(lambda a, b: (a[0], max(a[1], b[1]), a[2] + 1)).print()
    return env


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    build(env).execute("sentinel-features")


if __name__ == "__main__":
    main()
