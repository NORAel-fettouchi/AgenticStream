
"""Kafka source job with USGS event-time windows."""

import os

from pyflink.common import Duration, Time, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaOffsetsInitializer,
)
from pyflink.datastream.window import TumblingEventTimeWindows

from streaming.event_parser import (
    REJECTED_EVENT,
    VALID_EVENT,
    parse_event_time_record,
)
from streaming.flink_window_functions import (
    LATE_USGS_EVENTS,
    USGS_OBSERVATION_TYPE,
    UsgsEventCountReducer,
    UsgsObservationTimestampAssigner,
    UsgsZoneWindowAggregator,
)
from streaming.usgs_event_windows import (
    OTHER_SOURCE_ROUTE,
    REJECTED_ROUTE,
    USGS_ROUTE,
    classify_valid_record,
    format_late_observation,
    format_window_count,
    load_usgs_window_settings,
    observation_tuple,
)


def _env_bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes"}:
        return True
    if normalized in {"0", "false", "no"}:
        return False
    raise ValueError(f"{name} must be one of true/false, yes/no, or 1/0")


def _starting_offsets():
    configured = os.getenv(
        "AGENTICSTREAM_KAFKA_STARTING_OFFSETS",
        "earliest",
    ).strip().lower()
    if configured == "earliest":
        return KafkaOffsetsInitializer.earliest()
    if configured == "latest":
        return KafkaOffsetsInitializer.latest()
    raise ValueError(
        "AGENTICSTREAM_KAFKA_STARTING_OFFSETS must be 'earliest' or 'latest'"
    )


def main():
    settings = load_usgs_window_settings()
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    group_id = os.getenv(
        "AGENTICSTREAM_FLINK_GROUP_ID",
        "agenticstream-flink-smoke",
    ).strip()
    if not group_id:
        raise ValueError("AGENTICSTREAM_FLINK_GROUP_ID must not be empty")

    source_builder = (
        KafkaSource.builder()
        .set_bootstrap_servers("kafka:19092")
        .set_topics("data.raw")
        .set_group_id(group_id)
        .set_starting_offsets(_starting_offsets())
        .set_value_only_deserializer(SimpleStringSchema())
    )
    if _env_bool("AGENTICSTREAM_KAFKA_BOUNDED", False):
        source_builder.set_bounded(KafkaOffsetsInitializer.latest())
    source = source_builder.build()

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

    routed_events = valid_events.map(
        lambda record: classify_valid_record(
            record,
            settings.geo_cell_degrees,
        ),
        output_type=Types.TUPLE([Types.STRING(), Types.STRING()]),
    )
    other_valid_events = (
        routed_events.filter(lambda record: record[0] == OTHER_SOURCE_ROUTE)
        .map(lambda record: record[1], output_type=Types.STRING())
    )
    rejected_window_events = (
        routed_events.filter(lambda record: record[0] == REJECTED_ROUTE)
        .map(lambda record: record[1], output_type=Types.STRING())
    )
    usgs_observations = (
        routed_events.filter(lambda record: record[0] == USGS_ROUTE)
        .map(
            lambda record: observation_tuple(record[1]),
            output_type=USGS_OBSERVATION_TYPE,
        )
    )

    usgs_watermarks = (
        WatermarkStrategy.for_bounded_out_of_orderness(
            Duration.of_seconds(settings.out_of_order_seconds)
        )
        .with_timestamp_assigner(UsgsObservationTimestampAssigner())
        .with_idleness(Duration.of_seconds(settings.idle_timeout_seconds))
    )
    usgs_events = usgs_observations.assign_timestamps_and_watermarks(
        usgs_watermarks
    )

    usgs_events.map(
        lambda observation: observation[3],
        output_type=Types.STRING(),
    ).print("VALID_EVENT")
    other_valid_events.print("VALID_EVENT")
    rejected_events.print("REJECTED_EVENT")
    rejected_window_events.print("REJECTED_EVENT")

    completed_windows = (
        usgs_events.key_by(lambda observation: observation[0])
        .window(TumblingEventTimeWindows.of(Time.minutes(settings.window_minutes)))
        .allowed_lateness(0)
        .side_output_late_data(LATE_USGS_EVENTS)
        .reduce(
            UsgsEventCountReducer(),
            UsgsZoneWindowAggregator(),
            output_type=Types.STRING(),
        )
    )
    completed_windows.print("USGS_WINDOW_COUNT")
    completed_windows.get_side_output(LATE_USGS_EVENTS).map(
        format_late_observation,
        output_type=Types.STRING(),
    ).print("LATE_USGS_EVENT")

    env.execute("agenticstream-usgs-event-time-windows")


if __name__ == "__main__":
    main()
