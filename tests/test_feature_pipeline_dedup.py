"""Tests for the fixed feature pipeline: O(n) processing and correct written count."""

import json

import pytest

from ml.feature_pipeline import compute_and_store
from storage.sqlite_store import HistoricalStore


def _insert_events(store, n=3):
    for i in range(n):
        store.insert_raw_event({
            "event_id": f"evt-{i}",
            "source": "usgs",
            "event_type": "earthquake_observed",
            "event_time": "2026-01-01T00:00:00Z",
            "payload": {"magnitude": 4.0 + i * 0.1, "latitude": 1.0, "longitude": 2.0, "depth_km": 5.0},
        })


def test_compute_and_store_processes_each_event_once(tmp_path):
    """Each event should be processed exactly once: written count == number of events."""
    db = tmp_path / "h.db"
    store = HistoricalStore(db)
    try:
        _insert_events(store, n=3)
        written = compute_and_store(store)
        assert written == 3, f"Expected 3 features written, got {written}"

        # Re-running should upsert the same 3 features (idempotent).
        written2 = compute_and_store(store)
        assert written2 == 3, f"Expected 3 features on rerun, got {written2}"

        # Only 3 rows should exist in the features table.
        count = store._db.execute("SELECT COUNT(*) FROM features").fetchone()[0]
        assert count == 3, f"Expected 3 feature rows, got {count}"
    finally:
        store.close()


def test_compute_and_store_includes_all_features(tmp_path):
    """Each stored event should produce a feature row with expected fields."""
    db = tmp_path / "h.db"
    store = HistoricalStore(db)
    try:
        _insert_events(store, n=2)
        compute_and_store(store)

        rows = store._db.execute("SELECT entity_id, feature_json FROM features ORDER BY entity_id").fetchall()
        assert len(rows) == 2
        for row in rows:
            data = json.loads(row["feature_json"])
            assert "usgs_magnitude" in data
            assert "usgs_latitude" in data
            assert "usgs_longitude" in data
    finally:
        store.close()


def test_compute_and_store_with_no_events(tmp_path):
    """Zero events should produce zero features."""
    db = tmp_path / "h.db"
    store = HistoricalStore(db)
    try:
        written = compute_and_store(store)
        assert written == 0
        count = store._db.execute("SELECT COUNT(*) FROM features").fetchone()[0]
        assert count == 0
    finally:
        store.close()