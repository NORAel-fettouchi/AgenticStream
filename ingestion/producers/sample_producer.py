"""Send test events to data.raw.

Usage: python -m ingestion.producers.sample_producer [--count N] [--malformed]
"""
import argparse
import logging
import sys
import uuid
from datetime import datetime, timezone

from confluent_kafka import KafkaException, Producer

from ingestion.config import RAW_TOPIC, bootstrap_servers
from ingestion.schemas.event import EventValidationError, serialize_event

log = logging.getLogger("producer")


class DeliveryError(RuntimeError):
    """Kafka did not confirm the message."""


def producer_config(servers: str) -> dict:
    return {
        "bootstrap.servers": servers,
        "client.id": "agenticstream-sample-producer",
        "enable.idempotence": True,  # retries cannot create duplicates in a partition
        "acks": "all",
        "message.timeout.ms": 15000,  # total time allowed, retries included
    }


def build_event() -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "source": "github",
        "event_type": "issue_opened",
        "repository": "owner/project",
        "event_time": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        "payload": {"title": "Test issue"},
    }


def send(producer, topic: str, key: str, value: bytes, timeout: float = 20.0):
    """Send one message and wait for the broker acknowledgement."""
    result: dict = {}

    def on_delivery(error, message):
        result["error"], result["message"] = error, message

    producer.produce(topic, key=key.encode("utf-8"), value=value, on_delivery=on_delivery)
    remaining = producer.flush(timeout)
    if remaining or "error" not in result:
        raise DeliveryError(f"no acknowledgement after {timeout} s")
    if result["error"] is not None:
        raise DeliveryError(str(result["error"]))
    return result["message"]


def publish(producer, event: dict, topic: str = RAW_TOPIC):
    """Validate, serialize and send an event. The key keeps related events ordered."""
    value = serialize_event(event)
    return send(producer, topic, event.get("repository", event["source"]), value)


def main() -> int:
    parser = argparse.ArgumentParser(description="Send test events to data.raw")
    parser.add_argument("--count", type=int, default=1, help="number of valid events")
    parser.add_argument("--malformed", action="store_true", help="also send one invalid message")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    servers = bootstrap_servers()
    try:
        producer = Producer(producer_config(servers))
        metadata = producer.list_topics(timeout=10)  # fails fast if Kafka is unreachable
        if RAW_TOPIC not in metadata.topics:
            log.error("Topic %s does not exist. Check: docker compose logs kafka-init", RAW_TOPIC)
            return 1

        for _ in range(args.count):
            event = build_event()
            message = publish(producer, event)
            log.info("Delivered event_id=%s to %s partition=%d offset=%d",
                     event["event_id"], message.topic(), message.partition(), message.offset())

        if args.malformed:
            send(producer, RAW_TOPIC, "test", b"{this is not json")
            log.info("Delivered one malformed message (for the consumer test)")
    except KafkaException as exc:
        log.error("Kafka error with %s: %s", servers, exc)
        return 1
    except (DeliveryError, EventValidationError, BufferError) as exc:
        log.error("Event not sent: %s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
