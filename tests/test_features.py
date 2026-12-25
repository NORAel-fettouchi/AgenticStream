import json

import pytest

from ml.features import (
    extract_usgs_features,
    extract_gdacs_features,
    extract_correlation_features,
    extract_spatial_context,
    feature_id,
    FEATURE_VERSION,
)
from storage.sqlite_store import HistoricalStore


def test_usgs_features_normal():
    ev = {
        "event_id": "u1",
        "source": "usgs",
        "event_type": "earthquake_observed",
        "event_time": "2026-01-01T14:30:00Z",
        "payload": {"magnitude": 5.2, "depth_km": 10.5, "latitude": 1.0, "longitude": 2.0, "magnitude_type": "mw"},
    }
    f = extract_usgs_features(ev)
    assert f["usgs_magnitude"] == 5.2
    assert f["usgs_depth_km"] == 10.5
    assert f["usgs_event_hour"] == 14
    assert f["usgs_magnitude_type"] == 2


def test_usgs_missing_fields():
    ev = {"event_id": "u2", "source": "usgs", "event_type": "earthquake_observed",
          "event_time": "2026-01-01T00:00:00Z", "payload": {}}
    f = extract_usgs_features(ev)
    assert f["usgs_magnitude"] == 0.0
    assert f["usgs_depth_km"] == -1.0
    assert f["usgs_magnitude_type"] == -1


def test_gdacs_features():
    ev = {
        "event_id": "g1", "source": "gdacs", "event_type": "disaster_notification",
        "event_time": "2026-01-01T00:00:00Z",
        "payload": {"hazard_type_code": "EQ", "alert_level": "Red", "is_current": True,
                    "latitude": 1.0, "longitude": 2.0, "active_from": "2026-01-01T00:00:00Z",
                    "active_to": "2026-01-02T00:00:00Z"},
    }
    f = extract_gdacs_features(ev)
    assert f["gdacs_hazard_code"] == 0
    assert f["gdacs_alert_level"] == 2
    assert f["gdacs_has_active_interval"] == 1
    assert f["gdacs_active_duration_hours"] == 24.0
    assert f["gdacs_is_current"] == 1


def test_correlation_features():
    r = {
        "correlation_id": "c1", "correlation_type": "earthquake_disaster",
        "usgs_event_id": "u1", "gdacs_event_id": "g1", "status": "confirmed",
        "confidence_score": 0.85, "distance_km": 5.0, "temporal_match": True,
        "geographic_match": False, "temporal_difference_seconds": 100.0,
        "correlated_at": "2026-01-01T00:00:00Z",
    }
    f = extract_correlation_features(r)
    assert f["corr_status"] == 2
    assert f["corr_temporal_match"] == 1
    assert f["corr_geographic_match"] == 0
    assert f["corr_distance_km"] == 5.0


def test_feature_id_deterministic():
    assert feature_id("usgs_event", "u1", "1.0") == "usgs_event:u1:1.0"
    assert feature_id("usgs_event", "u1", "1.0") == feature_id("usgs_event", "u1", "1.0")


def test_spatial_context_empty():
    ev = {"event_id": "u1", "source": "usgs", "event_time": "2026-01-01T00:00:00Z",
          "payload": {"latitude": 0.0, "longitude": 0.0, "magnitude": 1.0}}
    f = extract_spatial_context([], ev)
    assert f["nearby_usgs_count_50km"] == 0
    assert f["max_nearby_magnitude"] == 0.0


def test_feature_pipeline_persist(tmp_path):
    from ml.feature_pipeline import compute_and_store
    store = HistoricalStore(tmp_path / "h.db")
    try:
        ev = {"event_id": "u1", "source": "usgs", "event_type": "earthquake_observed",
              "event_time": "2026-01-01T00:00:00Z",
              "payload": {"magnitude": 4.0, "latitude": 1.0, "longitude": 2.0, "depth_km": 5.0}}
        store.insert_raw_event(ev)
        n = compute_and_store(store)
        assert n == 1
        row = store._db.execute("SELECT * FROM features WHERE entity_id='u1'").fetchone()
        assert row is not None
        data = json.loads(row["feature_json"])
        assert "usgs_magnitude" in data
        # rerun is idempotent (upsert)
        n2 = compute_and_store(store)
        assert n2 == 1
        assert store._db.execute("SELECT COUNT(*) FROM features").fetchone()[0] == 1
    finally:
        store.close()
