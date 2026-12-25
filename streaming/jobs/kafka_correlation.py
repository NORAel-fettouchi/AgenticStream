"""Kafka source job with USGS/GDACS cross-source correlation (Phase 3.8).

Reads normalized events from Kafka ``data.raw``, correlates USGS earthquake
observations with GDACS earthquake notifications using the Phase 3.7
deterministic correlation engine, and writes correlation results to the
existing ``data.features`` Kafka topic.

This job runs independently of the Phase 3.6 USGS event-time window job.
Both jobs consume from ``data.raw`` with their own consumer groups. The
Phase 3.6 job is unchanged.

Event-time semantics are strictly respected:

* USGS ``event_time`` (earthquake origin time) is used only as data inside
  the correlation engine. It is never assigned to a Flink watermark in this
  job.
* GDACS ``event_time`` (notification/update time) is never used as an
  occurrence time. The GDACS ``active_from`` / ``active_to`` interval is
  used by the Phase 3.7 engine for temporal compatibility.
* Open-Meteo events are ignored. Their future ``valid_time`` values never
  advance any watermark here because this job uses
  ``WatermarkStrategy.no_watermarks()``.

State is bounded: USGS and GDACS events are kept in ``ListState`` with a
processing-time TTL. Correlation results are deduplicated using the
deterministic ``correlation_id`` from Phase 3.7, stored in a ``ValueState``
with the same TTL.
"""

from __future__ import annotations

import json

from pyflink.common import Duration, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaSink,
    KafkaRecordSerializationSchema,
    KafkaSource,
    KafkaOffsetsInitializer,
)
from pyflink.datastream.functions import (
    KeyedCoProcessFunction,
    RuntimeContext,
)
from pyflink.datastream.state import (
    ListStateDescriptor,
    StateTtlConfig,
    ValueStateDescriptor,
)

from streaming.correlation import (
    CorrelationConfig,
    correlate_pair,
)
from streaming.correlation.flink_integration import (
    GLOBAL_KEY,
    CorrelationJobSettings,
    event_from_wrapper,
    is_gdacs_notification,
    is_usgs_earthquake,
    parse_event_wrapper,
    serialize_correlation,
)
from streaming.event_parser import (
    REJECTED_EVENT,
    VALID_EVENT,
    parse_event_time_record,
)


class CorrelationCoProcessFunction(KeyedCoProcessFunction):
    """Correlate USGS and GDACS events using bounded Flink keyed state.

    Both input streams share one key (``GLOBAL_KEY``), so all events are
    processed by the same task instance. This avoids cell-boundary misses
    and simplifies deterministic deduplication by ``correlation_id``.
    """

    def __init__(
        self,
        config: CorrelationConfig,
        state_ttl_ms: int,
    ) -> None:
        self.config = config
        self.state_ttl_ms = state_ttl_ms
        self._usgs_state: object = None
        self._gdacs_state: object = None
        self._emitted_state: object = None

    def open(self, runtime_context: RuntimeContext) -> None:
        """Initialize Flink state with processing-time TTL."""

        ttl_config = (
            StateTtlConfig.new_builder(Duration.of_millis(self.state_ttl_ms))
            .set_update_type(StateTtlConfig.UpdateType.CreateAndAccess)
            .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
            .build()
        )

        usgs_descriptor = ListStateDescriptor("usgs_events", Types.STRING())
        usgs_descriptor.enable_time_to_live(ttl_config)
        self._usgs_state = runtime_context.get_list_state(usgs_descriptor)

        gdacs_descriptor = ListStateDescriptor("gdacs_events", Types.STRING())
        gdacs_descriptor.enable_time_to_live(ttl_config)
        self._gdacs_state = runtime_context.get_list_state(gdacs_descriptor)

        emitted_descriptor = ValueStateDescriptor(
            "emitted_correlation_ids", Types.STRING()
        )
        emitted_descriptor.enable_time_to_live(ttl_config)
        self._emitted_state = runtime_context.get_state(emitted_descriptor)

    # -- dedup helpers -----------------------------------------------------

    def _get_emitted_ids(self) -> set[str]:
        raw = self._emitted_state.value()
        if raw is None or not isinstance(raw, str) or not raw.strip():
            return set()
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, list):
                return {str(x) for x in parsed}
        except (json.JSONDecodeError, TypeError, ValueError):
            pass
        return set()

    def _save_emitted_ids(self, ids: set[str]) -> None:
        self._emitted_state.update(json.dumps(sorted(ids)))

    # -- correlation -------------------------------------------------------

    def _try_correlate(
        self,
        usgs_event: dict,
        gdacs_event: dict,
        emitted_ids: set[str],
    ):
        """Yield a serialized correlation result when a new match is found."""
        result = correlate_pair(usgs_event, gdacs_event, config=self.config)
        if result.status == "rejected":
            return
        if result.correlation_id in emitted_ids:
            return
        emitted_ids.add(result.correlation_id)
        yield (
            result.correlation_id,
            serialize_correlation(result),
        )

    def process_element1(
        self,
        usgs_record: str,
        ctx: KeyedCoProcessFunction.Context,
    ):
        """Process one USGS event from the first input stream."""

        wrapper = parse_event_wrapper(usgs_record)
        if wrapper is None:
            return
        usgs_event = event_from_wrapper(wrapper)
        if usgs_event is None:
            return

        self._usgs_state.add(usgs_record)

        emitted_ids = self._get_emitted_ids()
        gdacs_events = list(self._gdacs_state.get())

        for gdacs_record in gdacs_events:
            gdacs_wrapper = parse_event_wrapper(gdacs_record)
            if gdacs_wrapper is None:
                continue
            gdacs_event = event_from_wrapper(gdacs_wrapper)
            if gdacs_event is None:
                continue
            yield from self._try_correlate(usgs_event, gdacs_event, emitted_ids)

        self._save_emitted_ids(emitted_ids)

    def process_element2(
        self,
        gdacs_record: str,
        ctx: KeyedCoProcessFunction.Context,
    ):
        """Process one GDACS notification from the second input stream."""

        wrapper = parse_event_wrapper(gdacs_record)
        if wrapper is None:
            return
        gdacs_event = event_from_wrapper(wrapper)
        if gdacs_event is None:
            return

        self._gdacs_state.add(gdacs_record)

        emitted_ids = self._get_emitted_ids()
        usgs_events = list(self._usgs_state.get())

        for usgs_record in usgs_events:
            usgs_wrapper = parse_event_wrapper(usgs_record)
            if usgs_wrapper is None:
                continue
            usgs_event = event_from_wrapper(usgs_wrapper)
            if usgs_event is None:
                continue
            yield from self._try_correlate(usgs_event, gdacs_event, emitted_ids)

        self._save_emitted_ids(emitted_ids)


# ---------------------------------------------------------------------------
# Job entry point
# ---------------------------------------------------------------------------


def _starting_offsets(configured: str):
    if configured == "earliest":
        return KafkaOffsetsInitializer.earliest()
    if configured == "latest":
        return KafkaOffsetsInitializer.latest()
    raise ValueError(
        "CORRELATION_KAFKA_STARTING_OFFSETS must be 'earliest' or 'latest'"
    )


def main() -> None:
    settings = CorrelationJobSettings.from_environ()
    config = CorrelationConfig.from_environ()

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    state_ttl_ms = settings.state_ttl_hours * 60 * 60 * 1000

    group_id = settings.kafka_group_id.strip()
    if not group_id:
        raise ValueError("CORRELATION_KAFKA_GROUP_ID must not be empty")

    source_builder = (
        KafkaSource.builder()
        .set_bootstrap_servers(settings.kafka_bootstrap_servers)
        .set_topics(settings.kafka_topic)
        .set_group_id(group_id)
        .set_starting_offsets(_starting_offsets(settings.kafka_starting_offsets))
        .set_value_only_deserializer(SimpleStringSchema())
    )
    if settings.kafka_bounded:
        source_builder.set_bounded(KafkaOffsetsInitializer.latest())
    source = source_builder.build()

    raw_events = env.from_source(
        source,
        WatermarkStrategy.no_watermarks(),
        "AgenticStream Correlation Kafka Source",
    )

    classified = raw_events.map(
        parse_event_time_record,
        output_type=Types.TUPLE([Types.STRING(), Types.STRING()]),
    )

    valid_events = (
        classified.filter(lambda record: record[0] == VALID_EVENT)
        .map(lambda record: record[1], output_type=Types.STRING())
    )

    rejected_events = (
        classified.filter(lambda record: record[0] == REJECTED_EVENT)
        .map(lambda record: record[1], output_type=Types.STRING())
    )

    usgs_events = (
        valid_events.filter(is_usgs_earthquake)
        .key_by(lambda _: GLOBAL_KEY)
    )
    gdacs_events = (
        valid_events.filter(is_gdacs_notification)
        .key_by(lambda _: GLOBAL_KEY)
    )

    connected = usgs_events.connect(gdacs_events)

    correlations = connected.process(
        CorrelationCoProcessFunction(config, state_ttl_ms),
        output_type=Types.TUPLE([Types.STRING(), Types.STRING()]),
    )

    # Print streams for observability (logs).
    usgs_events.map(lambda r: r, output_type=Types.STRING()).print("CORR_USGS")
    gdacs_events.map(lambda r: r, output_type=Types.STRING()).print("CORR_GDACS")
    rejected_events.print("CORR_REJECTED")

    # Sink correlation results to the existing data.features topic.
    # Each record is a (correlation_id, JSON) tuple so Kafka keys are stable.
    sink = (
        KafkaSink.builder()
        .set_bootstrap_servers(settings.kafka_bootstrap_servers)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_key_serialization_schema(SimpleStringSchema())
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_topic(settings.output_topic)
        .build()
    )
    correlations.sink_to(sink)

    env.execute("agenticstream-cross-source-correlation")


if __name__ == "__main__":
    main()
