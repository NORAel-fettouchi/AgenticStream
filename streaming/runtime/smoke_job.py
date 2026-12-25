"""Run a local PyFlink DataStream and verify the Kafka connector artifact."""

from __future__ import annotations

import importlib.metadata
import zipfile
from pathlib import Path

from pyflink.common import Types
from pyflink.datastream import StreamExecutionEnvironment

FLINK_VERSION = "2.3.1"
KAFKA_CONNECTOR_JAR = (
    "flink-sql-connector-kafka-5.1.0-2.3.jar"
)
KAFKA_SOURCE_CLASS = (
    "org/apache/flink/connector/kafka/source/KafkaSource.class"
)


def double_value(value: int) -> int:
    return value * 2


def main() -> None:
    pyflink_version = importlib.metadata.version("apache-flink")
    if pyflink_version != FLINK_VERSION:
        raise RuntimeError(
            f"Expected PyFlink {FLINK_VERSION}, found {pyflink_version}"
        )

    connector_jar = Path("/opt/flink/lib") / KAFKA_CONNECTOR_JAR
    if not connector_jar.is_file():
        raise RuntimeError(f"Kafka connector JAR is missing: {connector_jar}")
    with zipfile.ZipFile(connector_jar) as archive:
        if KAFKA_SOURCE_CLASS not in archive.namelist():
            raise RuntimeError(
                f"KafkaSource class is missing from {connector_jar.name}"
            )

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    stream = (
        env.from_collection([1, 2, 3], type_info=Types.INT())
        .map(double_value, output_type=Types.INT())
    )

    results = stream.execute_and_collect()
    try:
        values = list(results)
    finally:
        results.close()

    expected = [2, 4, 6]
    if values != expected:
        raise RuntimeError(f"Unexpected PyFlink result: {values!r}")

    print(
        "PYFLINK_RUNTIME_OK "
        f"pyflink={pyflink_version} flink={FLINK_VERSION} "
        f"kafka_connector={KAFKA_CONNECTOR_JAR} result={values}"
    )


if __name__ == "__main__":
    main()
