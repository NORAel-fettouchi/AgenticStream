import json

import pytest

from streaming.event_parser import (
    EventParseError,
    REJECTED_EVENT,
    VALID_EVENT,
    parse_event,
    parse_event_record,
)


def make_event(source: str) -> dict:
    event = {
        "usgs": {
            "event_id": "usgs:us7000example:version",
            "source": "usgs",
            "event_type": "earthquake_observed",
            "event_time": "2026-12-24T21:00:00.123Z",
            "payload": {
                "logical_event_id": "usgs:us7000example",
                "native_id": "us7000example",
                "longitude": -73.9,
                "latitude": 40.7,
                "magnitude": 4.2,
            },
        },
        "gdacs": {
            "event_id": "gdacs:EQ:123:4:version",
            "source": "gdacs",
            "event_type": "disaster_notification",
            "event_time": "2026-12-24T21:00:00.000Z",
            "payload": {
                "logical_event_id": "gdacs:EQ:123:4",
                "hazard_type_code": "EQ",
                "gdacs_event_id": "123",
                "gdacs_episode_id": "4",
                "alert_level": "Orange",
            },
        },
        "open_meteo": {
            "event_id": "open_meteo:sample:2026-12-24T21:00:00Z:version",
            "source": "open_meteo",
            "event_type": "weather_forecast",
            "event_time": "2026-12-24T21:00:00Z",
            "payload": {
                "data_kind": "model_forecast",
                "location_id": "sample",
                "latitude": 34.02,
                "longitude": -6.84,
                "valid_time": "2026-12-24T21:00:00Z",
                "values": {"precipitation": 0.2},
                "units": {"precipitation": "mm"},
            },
        },
    }
    return event[source]


@pytest.mark.parametrize("source", ["usgs", "gdacs", "open_meteo"])
def test_parses_each_supported_connector_event(source):
    event = make_event(source)

    assert parse_event(json.dumps(event)) == event


def test_accepts_bytes_and_preserves_the_event_object():
    event = make_event("usgs")

    assert parse_event(json.dumps(event).encode("utf-8")) == event


def test_rejects_malformed_json_with_an_explicit_reason():
    with pytest.raises(EventParseError, match="invalid UTF-8 JSON"):
        parse_event('{"event_id":')


@pytest.mark.parametrize(
    "field",
    ["event_id", "source", "event_type", "event_time", "payload"],
)
def test_rejects_missing_required_fields(field):
    event = make_event("usgs")
    del event[field]

    with pytest.raises(EventParseError, match="missing fields"):
        parse_event(json.dumps(event))


@pytest.mark.parametrize(
    "field,value",
    [
        ("event_id", 17),
        ("source", ["usgs"]),
        ("source", ""),
        ("event_type", None),
        ("event_type", ""),
        ("event_time", 123),
        ("payload", []),
    ],
)
def test_rejects_incorrect_common_field_types(field, value):
    event = make_event("usgs")
    event[field] = value

    with pytest.raises(EventParseError):
        parse_event(json.dumps(event))


def test_rejects_unknown_sources():
    event = make_event("usgs")
    event["source"] = "unknown"

    with pytest.raises(EventParseError, match="unsupported source"):
        parse_event(json.dumps(event))


@pytest.mark.parametrize(
    "event_time,reason",
    [
        ("not-a-date", "ISO 8601"),
        ("2026-12-24T21:00:00", "time zone"),
    ],
)
def test_rejects_invalid_or_timezone_naive_event_times(event_time, reason):
    event = make_event("gdacs")
    event["event_time"] = event_time

    with pytest.raises(EventParseError, match=reason):
        parse_event(json.dumps(event))


def test_preserves_repository_and_source_specific_payload_fields():
    event = make_event("open_meteo")
    event["repository"] = "owner/project"
    event["payload"]["custom_source_detail"] = {
        "nested": ["kept", 1, True],
    }

    status, encoded = parse_event_record(json.dumps(event))

    assert status == VALID_EVENT
    assert json.loads(encoded) == event


def test_rejects_unrecognized_top_level_fields_using_the_common_schema():
    event = make_event("usgs")
    event["unrecognized"] = "not part of the shared envelope"

    with pytest.raises(EventParseError, match="unknown fields"):
        parse_event(json.dumps(event))


def test_invalid_record_is_tagged_with_reason_and_identifying_details():
    raw = '{"event_id":'

    status, encoded = parse_event_record(raw)
    rejected = json.loads(encoded)

    assert status == REJECTED_EVENT
    assert "invalid UTF-8 JSON" in rejected["reason"]
    assert len(rejected["raw_sha256"]) == 64
    assert rejected["raw_preview"] == raw


def test_invalid_utf8_is_rejected_without_raising_from_record_classifier():
    status, encoded = parse_event_record(b"\xff")

    assert status == REJECTED_EVENT
    assert "invalid UTF-8 JSON" in json.loads(encoded)["reason"]
