import json

import pytest

from ingestion.producers.sample_producer import (
    DeliveryError, build_event, producer_config, publish,
)


class FakeProducer:
    def __init__(self, error=None, remaining=0):
        self.error, self.remaining, self.sent = error, remaining, []

    def produce(self, topic, key, value, on_delivery):
        self.sent.append((topic, key, value))
        self.callback = on_delivery

    def flush(self, timeout):
        if not self.remaining:
            self.callback(self.error, "message")
        return self.remaining


def test_serialization():
    producer, event = FakeProducer(), build_event()
    publish(producer, event)
    topic, key, value = producer.sent[0]
    assert (topic, key) == ("data.raw", b"owner/project")
    assert json.loads(value) == event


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
