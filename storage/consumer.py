"""Kafka consumer that persists historical data to SQLite (Phase 4.1).

Reads ``data.raw`` and ``data.features``, writes to the historical store.
Offsets are committed only after the SQLite transaction commits.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time

from confluent_kafka import Consumer, KafkaException

from ingestion.config import bootstrap_servers
from ingestion.schemas.event import EventValidationError
from storage.sqlite_store import HistoricalStore, HistoricalStoreError
from streaming.event_parser import parse_event

log = logging.getLogger("historical_consumer")

RAW_TOPIC = "data.raw"
FEATURES_TOPIC = "data.features"


def consumer_config(servers: str, group_id: str) -> dict:
    return {
        "bootstrap.servers": servers,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }


def process_message(store: HistoricalStore, message) -> bool:
    """Persist one message. Return True if processed (or skipped as invalid)."""
    topic = message.topic()
    try:
        raw_value = message.value()
        if topic == RAW_TOPIC:
            event = parse_event(raw_value)
            store.insert_raw_event(
                event,
                kafka_partition=message.partition(),
                kafka_offset=message.offset(),
            )
        elif topic == FEATURES_TOPIC:
            result = json.loads(raw_value.decode("utf-8"))
            if not isinstance(result, dict):
                raise ValueError("correlation result must be a JSON object")
            store.insert_correlation(result)
        else:
            log.warning("Unknown topic %s; skipping", topic)
            return True
    except (EventValidationError, HistoricalStoreError, ValueError, json.JSONDecodeError) as exc:
        log.warning(
            "Skipped message topic=%s partition=%d offset=%d: %s",
            topic, message.partition(), message.offset(), exc,
        )
        return True
    return True


def consume(store, consumer, idle_timeout: float | None = None) -> None:
    last_message = time.monotonic()
    while idle_timeout is None or time.monotonic() - last_message < idle_timeout:
        message = consumer.poll(1.0)
        if message is None:
            continue
        if message.error():
            if message.error().fatal():
                raise KafkaException(message.error())
            log.error("Consumer error: %s", message.error())
            continue
        last_message = time.monotonic()
        process_message(store, message)
        consumer.commit(message=message, asynchronous=False)


def main() -> int:
    parser = argparse.ArgumentParser(description="Persist historical data from Kafka to SQLite")
    parser.add_argument("--group", default="historical-storage", help="consumer group id")
    parser.add_argument("--db", default=None, help="SQLite database path")
    parser.add_argument("--idle-timeout", type=float, help="exit after N seconds without messages")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    db_path = args.db
    if db_path is None:
        from ingestion.config import outbox_database_path
        # reuse sibling directory
        db_path = str(outbox_database_path().parent / "agenticstream-historical.sqlite3")

    store = HistoricalStore(db_path)
    consumer = None
    try:
        consumer = Consumer(consumer_config(bootstrap_servers(), args.group))
        consumer.subscribe([RAW_TOPIC, FEATURES_TOPIC])
        log.info("Listening on %s, %s -> %s", RAW_TOPIC, FEATURES_TOPIC, db_path)
        consume(store, consumer, args.idle_timeout)
    except KeyboardInterrupt:
        log.info("Stopped by user")
    except KafkaException as exc:
        log.error("Kafka error: %s", exc)
        return 1
    finally:
        if consumer is not None:
            consumer.close()
        store.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
