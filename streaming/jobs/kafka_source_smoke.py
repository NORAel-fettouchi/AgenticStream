
"""Kafka source smoke test with JSON parsing and event-time assignment."""

from pyflink.common import Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaOffsetsInitializer,
)

from streaming.event_parser import (
    REJECTED_EVENT,
    VALID_EVENT,
    parse_event_time_record,
)
from streaming.event_time import epoch_millis_from_record


class EventTimeTimestampAssigner(TimestampAssigner):
    """Extract event timestamps from normalized AgenticStream records."""

    def extract_timestamp(
        self,
        value: str,
        record_timestamp: int,
    ) -> int:
        return epoch_millis_from_record(value, record_timestamp)


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers("kafka:19092")
        .set_topics("data.raw")
        .set_group_id("agenticstream-flink-smoke")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_bounded(KafkaOffsetsInitializer.latest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    raw_events = env.from_source(
        source,
        WatermarkStrategy.no_watermarks(),
        "AgenticStream Kafka Source",
    )

    classified = raw_events.map(
        parse_event_time_record,
        output_type=Types.TUPLE([
            Types.STRING(),
            Types.STRING(),
        ]),
    )

    valid_events = (
        classified
        .filter(lambda record: record[0] == VALID_EVENT)
        .map(
            lambda record: record[1],
            output_type=Types.STRING(),
        )
    )

    rejected_events = (
        classified
        .filter(lambda record: record[0] == REJECTED_EVENT)
        .map(
            lambda record: record[1],
            output_type=Types.STRING(),
        )
    )

    valid_events = valid_events.assign_timestamps_and_watermarks(
        WatermarkStrategy.no_watermarks().with_timestamp_assigner(
            EventTimeTimestampAssigner()
        )
    )

    valid_events.print("VALID_EVENT")
    rejected_events.print("REJECTED_EVENT")

    env.execute("agenticstream-json-parsing-smoke")


if __name__ == "__main__":
    main()
