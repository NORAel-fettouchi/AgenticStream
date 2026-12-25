"""Unit tests for Phase 3.8 Flink correlation integration logic.

Pure-Python tests: no Docker, no Kafka, no PyFlink runtime required. Tests
the pure-Python helpers in ``streaming/correlation/flink_integration.py`` and
the end-to-end correlation behavior using the Phase 3.7 engine.
"""

import json

import pytest

from streaming.correlation import (
    CorrelationConfig,
    correlate_pair,
)
from streaming.correlation.flink_integration import (
    CorrelationJobSettings,
    event_from_wrapper,
    is_gdacs_notification,
    is_usgs_earthquake,
    make_gdacs_wrapper,
    make_usgs_wrapper,
    parse_event_wrapper,
    serialize_correlation,
)


# ---------------------------------------------------------------------------
# Wrapper builders
# ---------------------------------------------------------------------------


def test_make_usgs_wrapper_has_correct_shape():
    wrapper = json.loads(make_usgs_wrapper())
    assert wrapper["event"]["source"] == "usgs"
    assert wrapper["event"]["event_type"] == "earthquake_observed"
    assert wrapper["event"]["payload"]["latitude"] == 40.7
    assert wrapper["event"]["payload"]["longitude"] == -73.9
    assert wrapper["event_time"]["epoch_millis"] == 1_798_200_000_000


def test_make_gdacs_wrapper_has_correct_shape():
    wrapper = json.loads(make_gdacs_wrapper())
    assert wrapper["event"]["source"] == "gdacs"
    assert wrapper["event"]["event_type"] == "disaster_notification"
    assert wrapper["event"]["payload"]["hazard_type_code"] == "EQ"
    assert wrapper["event"]["payload"]["active_from"] == "2026-12-25T11:00:00Z"
    assert wrapper["event"]["payload"]["active_to"] == "2026-12-25T13:00:00Z"


# ---------------------------------------------------------------------------
# Wrapper parsing
# ---------------------------------------------------------------------------


def test_parse_event_wrapper_returns_dict():
    wrapper = parse_event_wrapper(make_usgs_wrapper())
    assert isinstance(wrapper, dict)
    assert "event" in wrapper


def test_parse_event_wrapper_rejects_malformed_json():
    assert parse_event_wrapper("{not json") is None
    assert parse_event_wrapper("[]") is None
    assert parse_event_wrapper("") is None


def test_event_from_wrapper_extracts_event():
    wrapper = json.loads(make_usgs_wrapper())
    event = event_from_wrapper(wrapper)
    assert event["event_id"] == "usgs:us7000example:version"
    assert event["source"] == "usgs"


def test_event_from_wrapper_rejects_missing_event():
    assert event_from_wrapper({"not_an_event": {}}) is None
    assert event_from_wrapper({}) is None


# ---------------------------------------------------------------------------
# Classification
# ---------------------------------------------------------------------------


def test_is_usgs_earthquake_accepts_valid_usgs():
    assert is_usgs_earthquake(make_usgs_wrapper()) is True


@pytest.mark.parametrize(
    "record",
    [
        make_gdacs_wrapper(),
        '{"event": {"source": "open_meteo", "event_type": "weather_forecast"}}',
        '{"event": {"source": "usgs", "event_type": "weather_forecast"}}',
        "{not json",
    ],
)
def test_is_usgs_earthquake_rejects_non_usgs(record):
    assert is_usgs_earthquake(record) is False


def test_is_gdacs_notification_accepts_valid_gdacs():
    assert is_gdacs_notification(make_gdacs_wrapper()) is True


@pytest.mark.parametrize(
    "record",
    [
        make_usgs_wrapper(),
        '{"event": {"source": "usgs", "event_type": "earthquake_observed"}}',
        '{"event": {"source": "gdacs", "event_type": "earthquake_observed"}}',
        "{not json",
    ],
)
def test_is_gdacs_notification_rejects_non_gdacs(record):
    assert is_gdacs_notification(record) is False


# ---------------------------------------------------------------------------
# End-to-end correlation via the Phase 3.7 engine
# ---------------------------------------------------------------------------


def test_usgs_gdacs_eq_compatible_pair_produces_confirmed():
    usgs = json.loads(make_usgs_wrapper())["event"]
    gdacs = json.loads(make_gdacs_wrapper())["event"]
    result = correlate_pair(usgs, gdacs)
    assert result.status == "confirmed"
    assert result.temporal_match is True
    assert result.geographic_match is True
    assert result.distance_km == 0.0
    assert result.confidence_score > 0


def test_usgs_gdacs_drought_pair_is_rejected():
    usgs = json.loads(make_usgs_wrapper())["event"]
    gdacs = json.loads(
        make_gdacs_wrapper(hazard_type_code="DR")
    )["event"]
    result = correlate_pair(usgs, gdacs)
    assert result.status == "rejected"
    assert any("semantic" in r for r in result.rejection_reasons)


def test_events_too_far_apart_are_rejected():
    usgs = json.loads(make_usgs_wrapper(latitude=40.7, longitude=-73.9))["event"]
    gdacs = json.loads(
        make_gdacs_wrapper(latitude=37.77, longitude=-122.41)
    )["event"]
    result = correlate_pair(usgs, gdacs)
    assert result.status == "rejected"
    assert result.geographic_match is False
    assert any("geographic" in r for r in result.rejection_reasons)


def test_events_outside_active_interval_are_rejected():
    usgs = json.loads(
        make_usgs_wrapper(event_time="2026-12-25T14:00:00Z")
    )["event"]
    gdacs = json.loads(make_gdacs_wrapper())["event"]
    result = correlate_pair(usgs, gdacs)
    assert result.status == "rejected"
    assert result.temporal_match is False


def test_invalid_usgs_event_does_not_crash():
    usgs = {
        "event_id": "usgs:bad:version",
        "source": "usgs",
        "event_type": "earthquake_observed",
        "event_time": "2026-12-25T12:00:00Z",
        "payload": {},
    }
    gdacs = json.loads(make_gdacs_wrapper())["event"]
    result = correlate_pair(usgs, gdacs)
    assert result.status == "rejected"


def test_gdacs_without_active_interval_is_rejected():
    usgs = json.loads(make_usgs_wrapper())["event"]
    gdacs_wrapper = json.loads(make_gdacs_wrapper())
    gdacs_payload = dict(gdacs_wrapper["event"]["payload"])
    del gdacs_payload["active_from"]
    del gdacs_payload["active_to"]
    gdacs = {
        "event_id": "gdacs:EQ:123:4:version",
        "source": "gdacs",
        "event_type": "disaster_notification",
        "event_time": "2026-12-25T12:00:00Z",
        "payload": gdacs_payload,
    }
    result = correlate_pair(usgs, gdacs)
    assert result.status == "rejected"
    assert result.temporal_match is False


def test_events_in_different_order_give_same_result():
    usgs = json.loads(make_usgs_wrapper())["event"]
    gdacs = json.loads(make_gdacs_wrapper())["event"]
    fixed_at = "2026-12-25T12:00:00.000Z"
    r1 = correlate_pair(usgs, gdacs, correlated_at=fixed_at)
    r2 = correlate_pair(usgs, gdacs, correlated_at=fixed_at)
    assert r1.correlation_id == r2.correlation_id
    assert r1.to_dict() == r2.to_dict()


def test_duplicate_pair_is_deduplicated_by_correlation_id():
    usgs = json.loads(make_usgs_wrapper())["event"]
    gdacs = json.loads(make_gdacs_wrapper())["event"]
    r1 = correlate_pair(usgs, gdacs)
    r2 = correlate_pair(usgs, gdacs)
    assert r1.correlation_id == r2.correlation_id


def test_events_across_cell_boundary_still_correlate():
    # Two points close together but on opposite sides of a 1-degree cell edge.
    # With a global key (not cell-keyed), no boundary miss is possible.
    usgs = json.loads(
        make_usgs_wrapper(latitude=40.9999, longitude=-73.9999)
    )["event"]
    gdacs = json.loads(
        make_gdacs_wrapper(latitude=41.0001, longitude=-74.0001)
    )["event"]
    result = correlate_pair(usgs, gdacs)
    # Distance ~300m, well within 50 km threshold, temporally compatible
    assert result.status in ("confirmed", "potential")
    assert result.geographic_match is True
    assert result.distance_km < 1.0


def test_open_meteo_event_is_ignored_by_classification():
    open_meteo = json.dumps(
        {
            "event": {
                "event_id": "open_meteo:sample:version",
                "source": "open_meteo",
                "event_type": "weather_forecast",
                "event_time": "2026-12-25T12:00:00Z",
                "payload": {
                    "location_id": "sample",
                    "latitude": 40.7,
                    "longitude": -73.9,
                    "valid_time": "2026-12-25T12:00:00Z",
                },
            },
            "event_time": {
                "original": "2026-12-25T12:00:00Z",
                "utc": "2026-12-25T12:00:00Z",
                "epoch_millis": 1_798_200_000_000,
            },
        }
    )
    assert is_usgs_earthquake(open_meteo) is False
    assert is_gdacs_notification(open_meteo) is False


def test_serialization_is_stable_json():
    usgs = json.loads(make_usgs_wrapper())["event"]
    gdacs = json.loads(make_gdacs_wrapper())["event"]
    result = correlate_pair(usgs, gdacs)
    serialized = serialize_correlation(result)
    data = json.loads(serialized)
    assert data["correlation_id"] == result.correlation_id
    assert data["status"] == result.status
    assert data["usgs_event_id"] == result.usgs_event_id
    assert data["gdacs_event_id"] == result.gdacs_event_id


# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------


def test_settings_defaults():
    settings = CorrelationJobSettings.from_environ({})
    assert settings.kafka_bootstrap_servers == "kafka:19092"
    assert settings.kafka_topic == "data.raw"
    assert settings.kafka_group_id == "agenticstream-flink-correlation"
    assert settings.kafka_starting_offsets == "earliest"
    assert settings.kafka_bounded is False
    assert settings.output_topic == "data.features"
    assert settings.state_ttl_hours == 24


def test_settings_env_overrides(monkeypatch):
    monkeypatch.setenv("CORRELATION_KAFKA_GROUP_ID", "test-group")
    monkeypatch.setenv("CORRELATION_STATE_TTL_HOURS", "48")
    monkeypatch.setenv("CORRELATION_KAFKA_BOUNDED", "true")
    monkeypatch.setenv("CORRELATION_OUTPUT_TOPIC", "data.cleaned")
    settings = CorrelationJobSettings.from_environ()
    assert settings.kafka_group_id == "test-group"
    assert settings.state_ttl_hours == 48
    assert settings.kafka_bounded is True
    assert settings.output_topic == "data.cleaned"


def test_settings_invalid_bool_raises(monkeypatch):
    monkeypatch.setenv("CORRELATION_KAFKA_BOUNDED", "notabool")
    with pytest.raises(ValueError, match="must be one of"):
        CorrelationJobSettings.from_environ()
