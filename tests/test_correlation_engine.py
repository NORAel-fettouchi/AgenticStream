"""Unit tests for the Phase 3.7 cross-source correlation engine.

Pure-Python tests: no Docker, no Kafka, no LLM. Covers semantic, geographic,
temporal and correlation rules plus determinism and malformed-input safety.
"""

import pytest

from streaming.correlation import (
    CorrelationConfig,
    CorrelationResult,
    correlate_pair,
)
from streaming.correlation.config import CorrelationConfigError
from streaming.correlation.engine import RULE_VERSION
from streaming.correlation.geometry import (
    BoundingBox,
    geographic_distance_km,
    haversine_distance_km,
    parse_gdacs_bbox,
    point_to_bbox_distance_km,
    validate_latitude,
    validate_longitude,
)
from streaming.correlation.result import confidence_level_from_score
from streaming.correlation.semantic import is_semantically_compatible
from streaming.correlation.temporal import (
    ActiveInterval,
    extract_active_interval,
    is_temporally_compatible,
    parse_event_time_ms,
    temporal_overlap_seconds,
)


def make_usgs_event(
    event_id="usgs:us7000example:version",
    event_time="2026-12-25T12:00:00Z",
    latitude=40.7,
    longitude=-73.9,
    magnitude=4.2,
    event_type="earthquake_observed",
):
    return {
        "event_id": event_id,
        "source": "usgs",
        "event_type": event_type,
        "event_time": event_time,
        "payload": {
            "logical_event_id": f"usgs:{event_id.split(':')[1]}",
            "native_id": "us7000example",
            "latitude": latitude,
            "longitude": longitude,
            "magnitude": magnitude,
        },
    }


def make_gdacs_event(
    event_id="gdacs:EQ:123:4:version",
    event_time="2026-12-25T12:00:00Z",
    hazard_type_code="EQ",
    latitude=40.7,
    longitude=-73.9,
    active_from="2026-12-25T11:00:00Z",
    active_to="2026-12-25T13:00:00Z",
    alert_level="Orange",
    bbox=None,
):
    payload = {
        "logical_event_id": f"gdacs:{hazard_type_code}:123:4",
        "hazard_type_code": hazard_type_code,
        "gdacs_event_id": "123",
        "gdacs_episode_id": "4",
        "latitude": latitude,
        "longitude": longitude,
        "active_from": active_from,
        "active_to": active_to,
        "alert_level": alert_level,
    }
    if bbox is not None:
        payload["bbox"] = bbox
    return {
        "event_id": event_id,
        "source": "gdacs",
        "event_type": "disaster_notification",
        "event_time": event_time,
        "payload": payload,
    }


# ---------------------------------------------------------------------------
# Semantic
# ---------------------------------------------------------------------------


def test_semantic_compatible_usgs_earthquake_and_gdacs_eq():
    assert is_semantically_compatible("earthquake_observed", "EQ") is True


@pytest.mark.parametrize("code", ["eq", "Eq", " eQ "])
def test_semantic_compatible_accepts_case_insensitive_eq(code):
    assert is_semantically_compatible("earthquake_observed", code) is True


@pytest.mark.parametrize(
    "usgs_type,gdacs_code",
    [
        ("earthquake_observed", "DR"),  # drought
        ("earthquake_observed", "TC"),  # tropical cyclone
        ("earthquake_observed", "FL"),  # flood
        ("earthquake_observed", None),
        ("earthquake_observed", ""),
        ("earthquake_observed", "UNKNOWN"),
        ("weather_forecast", "EQ"),
        ("disaster_notification", "EQ"),
    ],
)
def test_semantic_incompatible_pairs_are_rejected(usgs_type, gdacs_code):
    assert is_semantically_compatible(usgs_type, gdacs_code) is False


# ---------------------------------------------------------------------------
# Geographic
# ---------------------------------------------------------------------------


def test_validate_latitude_accepts_valid_range():
    assert validate_latitude(0) == 0.0
    assert validate_latitude(-90) == -90.0
    assert validate_latitude(90) == 90.0


@pytest.mark.parametrize("value", [None, "x", True, 91, -91, float("nan"), float("inf")])
def test_validate_latitude_rejects_invalid(value):
    with pytest.raises(Exception):
        validate_latitude(value)


def test_validate_longitude_accepts_valid_range():
    assert validate_longitude(0) == 0.0
    assert validate_longitude(-180) == -180.0
    assert validate_longitude(180) == 180.0


@pytest.mark.parametrize("value", [None, "x", True, 181, -181, float("nan")])
def test_validate_longitude_rejects_invalid(value):
    with pytest.raises(Exception):
        validate_longitude(value)


def test_haversine_same_point_is_zero():
    assert haversine_distance_km(40.7, -73.9, 40.7, -73.9) == 0.0


def test_haversine_distance_is_symmetric_and_positive():
    d1 = haversine_distance_km(40.7, -73.9, 34.0, -118.2)
    d2 = haversine_distance_km(34.0, -118.2, 40.7, -73.9)
    assert d1 == pytest.approx(d2, rel=1e-6)
    assert d1 > 0


def test_haversine_known_distance_approx():
    # Los Angeles (34.0522, -118.2437) to New York (40.7128, -74.0060) ~ 3935 km
    d = haversine_distance_km(34.0522, -118.2437, 40.7128, -74.0060)
    assert d == pytest.approx(3935, abs=50)


def test_parse_gdacs_bbox_valid_order():
    bbox = parse_gdacs_bbox([-74.0, -73.0, 40.0, 41.0])
    assert bbox.lonmin == -74.0
    assert bbox.lonmax == -73.0
    assert bbox.latmin == 40.0
    assert bbox.latmax == 41.0


@pytest.mark.parametrize(
    "value",
    [
        None,
        "not-a-list",
        [-74.0, -73.0, 40.0],  # only 3
        [-74.0, -73.0, 40.0, 41.0, 1.0],  # 5
        [-73.0, -74.0, 40.0, 41.0],  # lonmin > lonmax
        [-74.0, -73.0, 41.0, 40.0],  # latmin > latmax
        [None, -73.0, 40.0, 41.0],
        ["x", -73.0, 40.0, 41.0],
        [-200.0, -73.0, 40.0, 41.0],
        [-74.0, -73.0, 200.0, 41.0],
    ],
)
def test_parse_gdacs_bbox_rejects_invalid(value):
    with pytest.raises(Exception):
        parse_gdacs_bbox(value)


def test_point_to_bbox_inside_is_zero():
    bbox = BoundingBox(lonmin=-74.0, lonmax=-73.0, latmin=40.0, latmax=41.0)
    assert point_to_bbox_distance_km(40.5, -73.5, bbox) == 0.0


def test_point_to_bbox_outside_is_positive():
    bbox = BoundingBox(lonmin=-74.0, lonmax=-73.0, latmin=40.0, latmax=41.0)
    assert point_to_bbox_distance_km(45.0, -73.5, bbox) > 0


def test_geographic_distance_prefers_point_over_bbox():
    distance, method = geographic_distance_km(40.7, -73.9, (40.7, -73.9), None)
    assert distance == 0.0
    assert method == "haversine_point_to_point"


def test_geographic_distance_no_geometry_returns_none():
    distance, method = geographic_distance_km(40.7, -73.9, None, None)
    assert distance is None
    assert method == "no_usable_geometry"


# ---------------------------------------------------------------------------
# Temporal
# ---------------------------------------------------------------------------


def test_parse_event_time_ms_normalizes_to_utc():
    event = {"event_time": "2026-12-25T13:00:00+01:00"}
    assert parse_event_time_ms(event) == 1_798_200_000_000


def test_parse_event_time_ms_rejects_missing():
    with pytest.raises(Exception):
        parse_event_time_ms({})


def test_extract_active_interval_valid():
    payload = {"active_from": "2026-12-25T11:00:00Z", "active_to": "2026-12-25T13:00:00Z"}
    interval = extract_active_interval(payload)
    assert interval is not None
    assert interval.active_from_ms == 1_798_196_400_000  # 11:00 UTC
    assert interval.active_to_ms == 1_798_203_600_000  # 13:00 UTC


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"active_from": "2026-12-25T11:00:00Z"},
        {"active_to": "2026-12-25T13:00:00Z"},
        {"active_from": "not-a-date", "active_to": "2026-12-25T13:00:00Z"},
        {"active_from": "2026-12-25T13:00:00Z", "active_to": "2026-12-25T11:00:00Z"},
    ],
)
def test_extract_active_interval_rejects_invalid(payload):
    assert extract_active_interval(payload) is None


def test_is_temporally_compatible_inside_interval():
    interval = ActiveInterval(
        active_from_ms=1_798_196_400_000, active_to_ms=1_798_203_600_000
    )
    assert is_temporally_compatible(1_798_200_000_000, interval) is True  # 12:00


def test_is_temporally_compatible_outside_interval():
    interval = ActiveInterval(
        active_from_ms=1_798_196_400_000, active_to_ms=1_798_203_600_000
    )
    assert is_temporally_compatible(1_798_192_800_000, interval) is False  # before
    assert is_temporally_compatible(1_798_207_200_000, interval) is False  # after


def test_is_temporally_compatible_no_interval_is_false():
    assert is_temporally_compatible(1_798_200_000_000, None) is False


def test_temporal_tolerance_extends_interval():
    interval = ActiveInterval(
        active_from_ms=1_798_196_400_000, active_to_ms=1_798_203_600_000
    )
    # 10:55 is 5 minutes before active_from; with 600s tolerance it matches
    assert is_temporally_compatible(1_798_196_100_000, interval, tolerance_seconds=600) is True
    assert is_temporally_compatible(1_798_196_100_000, interval, tolerance_seconds=0) is False


def test_temporal_overlap_seconds_sign():
    interval = ActiveInterval(
        active_from_ms=1_798_196_400_000, active_to_ms=1_798_203_600_000
    )
    assert temporal_overlap_seconds(1_798_200_000_000, interval) == 0  # inside
    assert temporal_overlap_seconds(1_798_192_800_000, interval) < 0  # before
    assert temporal_overlap_seconds(1_798_207_200_000, interval) > 0  # after
    assert temporal_overlap_seconds(1_798_200_000_000, None) is None


# ---------------------------------------------------------------------------
# Correlation engine
# ---------------------------------------------------------------------------


def test_valid_correlation_confirmed():
    result = correlate_pair(make_usgs_event(), make_gdacs_event())
    assert result.status == "confirmed"
    assert result.temporal_match is True
    assert result.geographic_match is True
    assert result.distance_km == 0.0
    assert result.confidence_score > 0
    assert result.rejection_reasons == []
    assert result.correlation_type == "usgs_gdacs_earthquake"
    assert result.usgs_event_id == "usgs:us7000example:version"
    assert result.gdacs_event_id == "gdacs:EQ:123:4:version"


def test_gdacs_drought_not_correlated_with_usgs_earthquake():
    result = correlate_pair(
        make_usgs_event(), make_gdacs_event(hazard_type_code="DR")
    )
    assert result.status == "rejected"
    assert result.temporal_match is False or result.geographic_match is True
    assert "semantic_incompatible" in " ".join(result.rejection_reasons)


def test_gdacs_missing_hazard_code_rejected():
    gdacs = make_gdacs_event()
    del gdacs["payload"]["hazard_type_code"]
    result = correlate_pair(make_usgs_event(), gdacs)
    assert result.status == "rejected"
    assert any("semantic" in r for r in result.rejection_reasons)


def test_points_outside_distance_threshold_rejected():
    # San Francisco vs New York: ~4000 km, far above default 50 km
    usgs = make_usgs_event(latitude=40.7, longitude=-73.9)
    gdacs = make_gdacs_event(latitude=37.77, longitude=-122.41)
    result = correlate_pair(usgs, gdacs)
    assert result.status == "rejected"
    assert result.geographic_match is False
    assert any("geographic" in r for r in result.rejection_reasons)


def test_invalid_usgs_latitude_does_not_crash():
    usgs = make_usgs_event(latitude=91)
    result = correlate_pair(usgs, make_gdacs_event())
    assert result.status == "rejected"
    assert result.geographic_match is False


def test_invalid_usgs_longitude_does_not_crash():
    usgs = make_usgs_event(longitude=200)
    result = correlate_pair(usgs, make_gdacs_event())
    assert result.status == "rejected"


def test_gdacs_point_inside_bbox_matches():
    usgs = make_usgs_event(latitude=40.5, longitude=-73.5)
    gdacs = make_gdacs_event(
        latitude=None,
        longitude=None,
        bbox=[-74.0, -73.0, 40.0, 41.0],
    )
    result = correlate_pair(usgs, gdacs)
    assert result.geographic_match is True
    assert result.distance_km == 0.0


def test_gdacs_point_outside_bbox_no_match():
    usgs = make_usgs_event(latitude=45.0, longitude=-73.5)
    gdacs = make_gdacs_event(
        latitude=None,
        longitude=None,
        bbox=[-74.0, -73.0, 40.0, 41.0],
    )
    result = correlate_pair(usgs, gdacs)
    assert result.geographic_match is False


def test_malformed_gdacs_bbox_rejected_safely():
    usgs = make_usgs_event()
    gdacs = make_gdacs_event(latitude=None, longitude=None, bbox="not-a-list")
    result = correlate_pair(usgs, gdacs)
    assert result.status == "rejected"


def test_missing_coordinates_rejected_safely():
    usgs = make_usgs_event(latitude=None, longitude=None)
    result = correlate_pair(usgs, make_gdacs_event())
    assert result.status == "rejected"


def test_usgs_event_before_active_interval_rejected():
    usgs = make_usgs_event(event_time="2026-12-25T09:00:00Z")  # before 11:00
    gdacs = make_gdacs_event()
    result = correlate_pair(usgs, gdacs)
    assert result.status == "rejected"
    assert result.temporal_match is False


def test_usgs_event_after_active_interval_rejected():
    usgs = make_usgs_event(event_time="2026-12-25T14:00:00Z")  # after 13:00
    gdacs = make_gdacs_event()
    result = correlate_pair(usgs, gdacs)
    assert result.status == "rejected"
    assert result.temporal_match is False


def test_usgs_event_inside_active_interval_matches():
    usgs = make_usgs_event(event_time="2026-12-25T12:00:00Z")
    gdacs = make_gdacs_event()
    result = correlate_pair(usgs, gdacs)
    assert result.temporal_match is True
    assert result.temporal_difference_seconds == 0


def test_timezone_normalization_utc():
    # USGS at 13:00+01:00 = 12:00 UTC, inside GDACS 11:00-13:00 UTC
    usgs = make_usgs_event(event_time="2026-12-25T13:00:00+01:00")
    gdacs = make_gdacs_event()
    result = correlate_pair(usgs, gdacs)
    assert result.temporal_match is True


def test_boundary_active_from_matches():
    usgs = make_usgs_event(event_time="2026-12-25T11:00:00Z")
    gdacs = make_gdacs_event()
    result = correlate_pair(usgs, gdacs)
    assert result.temporal_match is True


def test_boundary_active_to_matches():
    usgs = make_usgs_event(event_time="2026-12-25T13:00:00Z")
    gdacs = make_gdacs_event()
    result = correlate_pair(usgs, gdacs)
    assert result.temporal_match is True


def test_missing_active_interval_rejected_no_invention():
    usgs = make_usgs_event()
    gdacs = make_gdacs_event(active_from=None, active_to=None)
    del gdacs["payload"]["active_from"]
    del gdacs["payload"]["active_to"]
    result = correlate_pair(usgs, gdacs)
    assert result.status == "rejected"
    assert result.temporal_match is False
    assert any("temporal_missing" in r for r in result.rejection_reasons)


def test_stable_deterministic_correlation_id():
    r1 = correlate_pair(make_usgs_event(), make_gdacs_event(), correlated_at="2026-12-25T12:00:00Z")
    r2 = correlate_pair(make_usgs_event(), make_gdacs_event(), correlated_at="2026-12-25T12:00:00Z")
    assert r1.correlation_id == r2.correlation_id
    # Different pair -> different id
    r3 = correlate_pair(make_usgs_event(event_id="usgs:other:version"), make_gdacs_event(), correlated_at="2026-12-25T12:00:00Z")
    assert r3.correlation_id != r1.correlation_id


def test_repeated_evaluation_same_result():
    fixed_at = "2026-12-25T12:00:00.000Z"
    r1 = correlate_pair(make_usgs_event(), make_gdacs_event(), correlated_at=fixed_at)
    r2 = correlate_pair(make_usgs_event(), make_gdacs_event(), correlated_at=fixed_at)
    assert r1.to_dict() == r2.to_dict()


def test_malformed_input_does_not_crash():
    usgs = {"event_id": "x", "source": "usgs", "event_type": "earthquake_observed"}
    gdacs = {"event_id": "y", "source": "gdacs", "event_type": "disaster_notification"}
    result = correlate_pair(usgs, gdacs)
    assert isinstance(result, CorrelationResult)
    assert result.status == "rejected"


def test_confidence_level_mapping():
    assert confidence_level_from_score(0.8, 0.7, 0.4) == "high"
    assert confidence_level_from_score(0.5, 0.7, 0.4) == "medium"
    assert confidence_level_from_score(0.1, 0.7, 0.4) == "low"
    assert confidence_level_from_score(0.0, 0.7, 0.4) == "none"


def test_config_defaults_and_env_overrides():
    config = CorrelationConfig.from_environ(
        {
            "CORRELATION_MAX_DISTANCE_KM": "100",
            "CORRELATION_TEMPORAL_TOLERANCE_SECONDS": "300",
            "CORRELATION_MIN_CONFIDENCE_CONFIRMED": "0.8",
            "CORRELATION_MIN_CONFIDENCE_POTENTIAL": "0.3",
            "CORRELATION_EARTH_RADIUS_KM": "6371",
        }
    )
    assert config.max_distance_km == 100.0
    assert config.temporal_tolerance_seconds == 300
    assert config.min_confidence_confirmed == 0.8
    assert config.min_confidence_potential == 0.3
    assert config.earth_radius_km == 6371.0


def test_config_invalid_values_raise():
    with pytest.raises(CorrelationConfigError):
        CorrelationConfig(max_distance_km=-10)
    with pytest.raises(CorrelationConfigError):
        CorrelationConfig(temporal_tolerance_seconds=-1)
    with pytest.raises(CorrelationConfigError):
        CorrelationConfig(min_confidence_confirmed=1.5)
    with pytest.raises(CorrelationConfigError):
        CorrelationConfig(min_confidence_potential=0.8, min_confidence_confirmed=0.4)


def test_result_to_dict_contains_required_fields():
    result = correlate_pair(make_usgs_event(), make_gdacs_event())
    data = result.to_dict()
    for field in (
        "correlation_id",
        "correlation_type",
        "usgs_event_id",
        "gdacs_event_id",
        "correlated_at",
        "status",
        "confidence_score",
        "confidence_level",
        "temporal_match",
        "geographic_match",
        "distance_km",
        "temporal_difference_seconds",
        "evidence",
        "rejection_reasons",
    ):
        assert field in data
    assert isinstance(data["rejection_reasons"], list)
    assert isinstance(data["evidence"], dict)
    assert data["evidence"]["rule_version"] == RULE_VERSION


def test_config_cannot_exceed_potential_over_confirmed():
    with pytest.raises(CorrelationConfigError):
        CorrelationConfig(min_confidence_potential=0.9, min_confidence_confirmed=0.5)
