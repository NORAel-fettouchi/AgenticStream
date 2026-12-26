import json

import pytest

from ingestion.producers import sample_producer
from ingestion.producers.sample_producer import (
    DeliveryError,
    KafkaEventPublisher,
    build_event,
    producer_config,
    publish,
)
from ingestion.schemas.event import EventValidationError


class FakeMessage:
    def topic(self):
        return "data.raw"

    def partition(self):
        return 0

    def offset(self):
        return 1


class FakeProducer:
    def __init__(self, error=None, remaining=0):
        self.error, self.remaining, self.sent = error, remaining, []
        self.flush_calls = []

    def produce(self, topic, key, value, on_delivery):
        self.sent.append((topic, key, value))
        self.callback = on_delivery

    def flush(self, timeout):
        self.flush_calls.append(timeout)
        if not self.remaining and hasattr(self, "callback"):
            self.callback(self.error, FakeMessage())
        return self.remaining

    def list_topics(self, timeout):
        return type("Metadata", (), {"topics": {"data.raw": object()}})()


def test_serialization():
    producer, event = FakeProducer(), build_event()
    publish(producer, event)
    topic, key, value = producer.sent[0]
    assert (topic, key) == ("data.raw", event["event_id"].encode("utf-8"))
    assert json.loads(value) == event


def test_logical_event_id_is_the_stable_kafka_key():
    producer, event = FakeProducer(), build_event()
    event["payload"]["logical_event_id"] = "usgs:earthquake-1"

    publish(producer, event)

    assert producer.sent[0][1] == b"usgs:earthquake-1"


def test_event_ids_are_unique():
    assert build_event()["event_id"] != build_event()["event_id"]


def test_idempotence_is_enabled():
    config = producer_config("x:9092")
    assert config["enable.idempotence"] is True
    assert config["acks"] == "all"


@pytest.mark.parametrize("producer", [FakeProducer(error="broker down"), FakeProducer(remaining=1)])
def test_delivery_failure_is_reported(producer):
    with pytest.raises(DeliveryError):
        publish(producer, build_event())


def test_invalid_event_is_rejected_before_produce():
    producer = FakeProducer()
    event = build_event()
    event["event_time"] = "not-a-timestamp"

    with pytest.raises(EventValidationError):
        publish(producer, event)

    assert producer.sent == []


def test_shared_publisher_verifies_topic_and_flushes_on_close():
    producer = FakeProducer()
    publisher = KafkaEventPublisher(producer)

    publisher.verify_topic()
    publisher.publish(build_event())
    publisher.close()

    assert producer.flush_calls == [20.0, 20.0]


def test_sample_cli_preserves_malformed_option(monkeypatch):
    producer = FakeProducer()
    monkeypatch.setattr(sample_producer, "Producer", lambda config: producer)
    monkeypatch.setattr(sample_producer, "bootstrap_servers", lambda: "unused:9092")

    assert sample_producer.main(["--malformed"]) == 0
    assert [value for _, _, value in producer.sent][-1] == b"{this is not json"
