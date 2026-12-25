import json
from datetime import datetime, timezone

import pytest

from streaming.event_parser import (
    REJECTED_EVENT,
    VALID_EVENT,
    parse_event_time_record,
)
from streaming.event_time import (
    EventTimeError,
    epoch_millis_from_record,
    normalize_event_time,
)


@pytest.mark.parametrize(
    "value,expected_utc,expected_millis",
    [
        ("2026-12-25T12:00:00Z", "2026-12-25T12:00:00Z", 1_798_200_000_000),
        (
            "2026-12-25T13:00:00+01:00",
            "2026-12-25T12:00:00Z",
            1_798_200_000_000,
        ),
        (
            "2026-12-25T07:00:00-05:00",
            "2026-12-25T12:00:00Z",
            1_798_200_000_000,
        ),
    ],
)
def test_normalizes_utc_and_timezone_offsets(value, expected_utc, expected_millis):
    normalized = normalize_event_time(value)

    assert normalized.original == value
    assert normalized.utc_iso == expected_utc
    assert normalized.epoch_millis == expected_millis


@pytest.mark.parametrize(
    "value,reason",
    [
        ("not-a-date", "valid ISO 8601"),
        ("2026-12-25T12:00:00", "timezone"),
        ("", "non-empty"),
        (None, "non-empty"),
        ("0001-01-01T00:00:00+01:00", "represented as a UTC timestamp"),
    ],
)
def test_rejects_invalid_or_timezone_naive_times(value, reason):
    with pytest.raises(EventTimeError, match=reason):
        normalize_event_time(value)


def make_event(source):
    envelope = {
        "event_id": "sample:event:version",
        "source": source,
        "event_type": {
            "usgs": "earthquake_observed",
            "gdacs": "disaster_notification",
            "open_meteo": "weather_forecast",
        }[source],
        "event_time": "2026-12-25T13:00:00+01:00",
        "payload": {"source_detail": {"preserve": [1, 2, 3]}},
    }
    if source == "open_meteo":
        envelope["event_time"] = "2027-01-01T00:00:00Z"
        envelope["payload"]["valid_time"] = envelope["event_time"]
    return envelope


@pytest.mark.parametrize("source", ["usgs", "gdacs", "open_meteo"])
def test_adds_normalized_time_and_preserves_event_for_each_source(source):
    event = make_event(source)

    status, encoded = parse_event_time_record(json.dumps(event))
    result = json.loads(encoded)

    assert status == VALID_EVENT
    assert result["event"] == event
    assert result["event_time"]["original"] == event["event_time"]
    assert result["event_time"]["utc"] == (
        "2027-01-01T00:00:00Z"
        if source == "open_meteo"
        else "2026-12-25T12:00:00Z"
    )
    assert isinstance(result["event_time"]["epoch_millis"], int)


def test_future_open_meteo_valid_time_is_preserved_and_normalized():
    event = make_event("open_meteo")

    status, encoded = parse_event_time_record(json.dumps(event))
    result = json.loads(encoded)
    future_time = datetime.fromtimestamp(
        result["event_time"]["epoch_millis"] / 1000, tz=timezone.utc
    )

    assert status == VALID_EVENT
    assert future_time > datetime(2026, 12, 25, tzinfo=timezone.utc)
    assert result["event"]["payload"]["valid_time"] == event["payload"]["valid_time"]


def test_normalized_epoch_millis_can_be_used_as_a_flink_timestamp():
    event = make_event("usgs")
    _, record = parse_event_time_record(json.dumps(event))

    assert epoch_millis_from_record(record) == 1_798_200_000_000


@pytest.mark.parametrize(
    "event_time",
    ["invalid", "2026-12-25T12:00:00"],
)
def test_time_errors_are_classified_as_rejections(event_time):
    event = make_event("usgs")
    event["event_time"] = event_time

    status, encoded = parse_event_time_record(json.dumps(event))

    assert status == REJECTED_EVENT
    assert json.loads(encoded)["reason"]
