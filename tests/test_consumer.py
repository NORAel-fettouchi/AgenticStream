import pytest

from ingestion.consumers.raw_consumer import handle_message
from ingestion.producers.sample_producer import build_event
from ingestion.schemas.event import deserialize_event, serialize_event


class FakeMessage:
    def __init__(self, value):
        self._value = value

    def value(self):
        return self._value

    def partition(self):
        return 0

    def offset(self):
        return 7


def test_deserialization_round_trip():
    event = build_event()
    event["payload"] = {"title": "Événement accentué"}
    assert deserialize_event(serialize_event(event)) == event


@pytest.mark.parametrize("raw", [None, b"", b"{bad", b"\xff\xfe", b"[1, 2]", b"{}", b"NaN"])
def test_malformed_message_is_skipped(raw):
    assert handle_message(FakeMessage(raw)) is None
