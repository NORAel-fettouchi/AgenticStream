"""Publish events to data.raw and provide the sample-producer CLI.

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
DELIVERY_TIMEOUT_SECONDS = 20.0
METADATA_TIMEOUT_SECONDS = 10.0


class DeliveryError(RuntimeError):
    """Kafka did not confirm the message."""


class TopicNotFoundError(RuntimeError):
    """The required Kafka topic does not exist."""


def producer_config(
    servers: str,
    client_id: str = "agenticstream-sample-producer",
) -> dict:
    return {
        "bootstrap.servers": servers,
        "client.id": client_id,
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


def send(
    producer,
    topic: str,
    key: str,
    value: bytes,
    timeout: float = DELIVERY_TIMEOUT_SECONDS,
):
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


def event_key(event: dict) -> str:
    """Use a logical-event key when available, otherwise the stable event ID."""
    payload = event["payload"]
    logical_event_id = payload.get("logical_event_id")
    if isinstance(logical_event_id, str) and logical_event_id.strip():
        return logical_event_id
    return event["event_id"]


def publish(producer, event: dict, topic: str = RAW_TOPIC):
    """Validate, serialize and send an event. The key keeps related events ordered."""
    value = serialize_event(event)
    return send(producer, topic, event_key(event), value)


class KafkaEventPublisher:
    """Validated synchronous publisher shared by ingestion applications."""

    def __init__(
        self,
        producer: Producer,
        topic: str = RAW_TOPIC,
        delivery_timeout: float = DELIVERY_TIMEOUT_SECONDS,
    ) -> None:
        self.producer = producer
        self.topic = topic
        self.delivery_timeout = delivery_timeout
        self._closed = False

    def verify_topic(self) -> None:
        """Fail before ingestion if the configured topic is unavailable."""
        metadata = self.producer.list_topics(timeout=METADATA_TIMEOUT_SECONDS)
        if self.topic not in metadata.topics:
            raise TopicNotFoundError(
                f"Topic {self.topic} does not exist. "
                "Check: docker compose logs kafka-init"
            )

    def publish(self, event: dict):
        """Validate and publish one event, waiting for its delivery result."""
        if self._closed:
            raise DeliveryError("publisher is closed")
        value = serialize_event(event)
        return send(
            self.producer,
            self.topic,
            event_key(event),
            value,
            timeout=self.delivery_timeout,
        )

    def flush(self, timeout: float = DELIVERY_TIMEOUT_SECONDS) -> None:
        """Wait for any queued Kafka messages and fail if they remain."""
        remaining = self.producer.flush(timeout)
        if remaining:
            raise DeliveryError(f"{remaining} message(s) remain after {timeout} s")

    def close(self) -> None:
        """Flush outstanding messages once; confluent Producer has no close API."""
        if self._closed:
            return
        try:
            self.flush(self.delivery_timeout)
        finally:
            self._closed = True


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Send test events to data.raw")
    parser.add_argument("--count", type=int, default=1, help="number of valid events")
    parser.add_argument("--malformed", action="store_true", help="also send one invalid message")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    servers = bootstrap_servers()
    publisher: KafkaEventPublisher | None = None
    exit_code = 0
    try:
        publisher = KafkaEventPublisher(Producer(producer_config(servers)))
        publisher.verify_topic()

        for _ in range(args.count):
            event = build_event()
            message = publisher.publish(event)
            log.info("Delivered event_id=%s to %s partition=%d offset=%d",
                     event["event_id"], message.topic(), message.partition(), message.offset())

        if args.malformed:
            send(
                publisher.producer,
                RAW_TOPIC,
                "test",
                b"{this is not json",
                timeout=publisher.delivery_timeout,
            )
            log.info("Delivered one malformed message (for the consumer test)")
    except KafkaException as exc:
        log.error("Kafka error with %s: %s", servers, exc)
        exit_code = 1
    except (DeliveryError, EventValidationError, TopicNotFoundError, BufferError) as exc:
        log.error("Event not sent: %s", exc)
        exit_code = 1
    finally:
        if publisher is not None:
            try:
                publisher.close()
            except (DeliveryError, KafkaException) as exc:
                log.error("Kafka publisher shutdown failed: %s", exc)
                exit_code = 1
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
