"""Read and display events from data.raw. Stop with Ctrl+C.

Usage: python -m ingestion.consumers.raw_consumer [--group NAME] [--idle-timeout SECONDS]
"""
import argparse
import json
import logging
import sys
import time

from confluent_kafka import Consumer, KafkaException

from ingestion.config import RAW_TOPIC, bootstrap_servers
from ingestion.schemas.event import EventValidationError, deserialize_event

log = logging.getLogger("consumer")


def consumer_config(servers: str, group_id: str) -> dict:
    return {
        "bootstrap.servers": servers,
        "group.id": group_id,
        "auto.offset.reset": "earliest",  # a new group reads from the beginning
    }


def handle_message(message) -> dict | None:
    """Return the event, or None (with a warning) if the message is malformed."""
    try:
        return deserialize_event(message.value())
    except EventValidationError as exc:
        log.warning("Skipped malformed message partition=%d offset=%d: %s",
                    message.partition(), message.offset(), exc)
        return None


def consume(consumer, idle_timeout: float | None = None) -> None:
    """Poll until interrupted, or until idle_timeout seconds pass without a message."""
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
        event = handle_message(message)
        if event is not None:
            log.info("partition=%d offset=%d %s",
                     message.partition(), message.offset(), json.dumps(event))


def main() -> int:
    parser = argparse.ArgumentParser(description="Display events from data.raw")
    parser.add_argument("--group", default="raw-test-consumer", help="consumer group id")
    parser.add_argument("--idle-timeout", type=float, help="exit after N seconds without messages")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    servers = bootstrap_servers()
    consumer = None
    try:
        consumer = Consumer(consumer_config(servers, args.group))
        metadata = consumer.list_topics(timeout=10)
        if RAW_TOPIC not in metadata.topics:
            log.error("Topic %s does not exist. Check: docker compose logs kafka-init", RAW_TOPIC)
            return 1
        consumer.subscribe([RAW_TOPIC])
        log.info("Listening on %s (%s). Press Ctrl+C to stop.", RAW_TOPIC, servers)
        consume(consumer, args.idle_timeout)
    except KeyboardInterrupt:
        log.info("Stopped by user")
    except KafkaException as exc:
        log.error("Kafka error with %s: %s", servers, exc)
        return 1
    finally:
        if consumer is not None:
            consumer.close()  # commits offsets and leaves the group
    return 0


if __name__ == "__main__":
    sys.exit(main())
