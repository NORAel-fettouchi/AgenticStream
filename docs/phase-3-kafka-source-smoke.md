# Phase 3.3 — PyFlink Kafka Source Smoke Test

## 1. Objective

Validate the real connectivity between the PyFlink 2.3.1 runtime and the Kafka broker deployed through Docker Compose.

The test verifies that Flink can:
- Connect to the Kafka broker through the Docker network.
- Resolve the Kafka service hostname.
- Subscribe to the `data.raw` topic.
- Read existing Kafka messages.
- Deserialize Kafka message values as UTF-8 strings.

This is a connectivity and ingestion smoke test, not yet a complete stream-processing pipeline.

## 2. Architecture

```text
Docker Compose network: agenticstream_default

PyFlink 2.3.1 container
        |
        | KafkaSource
        | bootstrap.servers=kafka:19092
        |
        v
Kafka broker
        |
        v
Topic: data.raw
        |
        v
UTF-8 String deserialization
        |
        v
Flink print sink
```

## 3. Configuration

| Parameter | Value |
|---|---|
| Flink version | 2.3.1 |
| PyFlink version | 2.3.1 |
| Kafka connector | flink-sql-connector-kafka-5.1.0-2.3.jar |
| Docker network | agenticstream_default |
| Kafka service hostname | kafka |
| Internal Kafka listener | kafka:19092 |
| Source topic | data.raw |
| Consumer group | agenticstream-flink-smoke |
| Starting offsets | earliest |
| Stopping offsets | latest |
| Deserializer | SimpleStringSchema (UTF-8) |

The dedicated consumer group avoids reusing the application's existing consumer group.

The bounded source reads from the earliest available offsets and stops at the latest offsets determined when the job starts.

## 4. Docker network verification

The Kafka container was inspected using:

```powershell
docker inspect agenticstream-kafka-1 --format '{{json .NetworkSettings.Networks}}'
```

Verified network:
- `agenticstream_default`

Verified DNS aliases:
- `agenticstream-kafka-1`
- `kafka`

Therefore, the Flink container can use `kafka:19092` to reach the broker through the internal Docker listener.

## 5. PyFlink API verification

The following components were successfully imported:
- `KafkaSource`
- `KafkaOffsetsInitializer`
- `SimpleStringSchema`

The Kafka source builder exposes the required methods:
- `set_bootstrap_servers`
- `set_topics`
- `set_group_id`
- `set_starting_offsets`
- `set_bounded`
- `set_value_only_deserializer`
- `build`

The inspected method signatures matched the implementation used by the smoke test.

## 6. Execution

The test was launched from PowerShell:

```powershell
docker run --rm --network agenticstream_default --entrypoint python agenticstream-pyflink-runtime:2.3.1 -c "from pyflink.datastream import StreamExecutionEnvironment; from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer; from pyflink.common.serialization import SimpleStringSchema; from pyflink.common import WatermarkStrategy; env=StreamExecutionEnvironment.get_execution_environment(); env.set_parallelism(1); source=KafkaSource.builder().set_bootstrap_servers('kafka:19092').set_topics('data.raw').set_group_id('agenticstream-flink-smoke').set_starting_offsets(KafkaOffsetsInitializer.earliest()).set_bounded(KafkaOffsetsInitializer.latest()).set_value_only_deserializer(SimpleStringSchema()).build(); env.from_source(source, WatermarkStrategy.no_watermarks(), 'KafkaSource data.raw').print(); env.execute('AgenticStream Kafka Source Smoke Test')"
```

## 7. Observed results

The terminal output contained real JSON events from the `data.raw` topic.

Examples of observed source types:

### GDACS

Events with:
- `source`: `gdacs`
- `event_type`: `disaster_notification`
- Event metadata and alert levels.
- Geographic coordinates and bounding boxes.
- Active-period metadata (`active_from`, `active_to`).
- Retrieval and version metadata.

### USGS

Events with:
- `source`: `usgs`
- `event_type`: `earthquake_observed`
- Earthquake coordinates.
- Magnitude and depth.
- Event time and source update time.
- Stable event identity and version fingerprint.

The output confirms that Flink received and deserialized real Kafka messages from both sources.

## 8. Validation status

| Validation | Result |
|---|---|
| Docker network connectivity | Passed |
| Kafka hostname resolution | Passed |
| Kafka source API imports | Passed |
| Kafka topic subscription | Passed |
| Reading real GDACS messages | Passed |
| Reading real USGS messages | Passed |
| JSON message value deserialization | Passed |
| Normal job termination | Pending confirmation from terminal's final lines |

## 9. Limitations

This test does not yet:
- Parse JSON into structured Flink records.
- Validate source-specific schemas.
- Extract event timestamps.
- Configure event-time watermarks.
- Perform temporal or spatial correlation.
- Produce messages to `data.cleaned` or `data.features`.
- Implement checkpointing or production recovery behavior.

The `print()` sink is only for development verification.

## 10. Next steps

1. Confirm normal completion of the bounded Kafka source job.
2. Implement JSON parsing and validation in PyFlink.
3. Normalize the common event envelope.
4. Preserve source-specific fields and timestamp semantics.
5. Add event-time processing and watermarks.
6. Implement temporal and spatial correlation.
7. Publish derived records to downstream Kafka topics.

## 11. Important data semantics

The source timestamp must not be interpreted identically for every source.

- USGS `event_time` represents the earthquake origin time.
- GDACS `event_time` represents notification/update metadata; it is not necessarily the hazard occurrence time.
- Open-Meteo `event_time` represents the forecast valid time and can be in the future.

These distinctions must be preserved when implementing event-time processing and cross-source correlation.