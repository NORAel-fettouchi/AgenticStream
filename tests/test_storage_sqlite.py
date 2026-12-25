import json
from datetime import datetime, timezone

import pytest

from storage.sqlite_store import HistoricalStore, HistoricalStoreError

# helper to build a valid event
def make_event(event_id="evt-1", source="usgs", event_type="earthquake_observed"):
    return {
        "event_id": event_id,
        "source": source,
        "event_type": event_type,
        "event_time": "2026-01-01T00:00:00Z",
        "payload": {"magnitude": 4.5, "latitude": 1.0, "longitude": 2.0, "depth_km": 10.0},
    }


def make_correlation(cid="corr-1"):
    return {
        "correlation_id": cid,
        "correlation_type": "earthquake_disaster",
        "usgs_event_id": "u1",
        "gdacs_event_id": "g1",
        "status": "confirmed",
        "confidence_score": 0.9,
        "distance_km": 12.5,
        "temporal_match": True,
        "geographic_match": True,
        "correlated_at": "2026-01-01T00:00:00Z",
    }


def test_schema_created(tmp_path):
    db = tmp_path / "h.db"
    store = HistoricalStore(db)
    try:
        for table in ("raw_events", "correlations", "features", "predictions"):
            row = store._db.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name=?", (table,)
            ).fetchone()
            assert row is not None, table
    finally:
        store.close()


def test_insert_raw_event_and_retrieve(tmp_path):
    store = HistoricalStore(tmp_path / "h.db")
    try:
        ev = make_event()
        assert store.insert_raw_event(ev, kafka_partition=0, kafka_offset=7) is True
        row = store.get_raw_event("evt-1")
        assert row is not None
        assert row["source"] == "usgs"
        assert row["kafka_partition"] == 0
        assert row["kafka_offset"] == 7
        assert store.count_raw_events() == 1
    finally:
        store.close()


def test_dedup_raw_event_by_event_id(tmp_path):
    store = HistoricalStore(tmp_path / "h.db")
    try:
        ev = make_event()
        assert store.insert_raw_event(ev) is True
        assert store.insert_raw_event(ev) is False
        assert store.count_raw_events() == 1
    finally:
        store.close()


def test_insert_correlation_and_dedup(tmp_path):
    store = HistoricalStore(tmp_path / "h.db")
    try:
        c = make_correlation()
        assert store.insert_correlation(c) is True
        assert store.insert_correlation(c) is False
        assert store.count_correlations() == 1
        row = store.get_correlation("corr-1")
        assert row is not None
        assert row["status"] == "confirmed"
    finally:
        store.close()


def test_invalid_event_raises(tmp_path):
    store = HistoricalStore(tmp_path / "h.db")
    try:
        with pytest.raises(HistoricalStoreError):
            store.insert_raw_event({"event_id": "x"})
    finally:
        store.close()


def test_missing_correlation_field_raises(tmp_path):
    store = HistoricalStore(tmp_path / "h.db")
    try:
        with pytest.raises(HistoricalStoreError):
            store.insert_correlation({"correlation_id": "c"})
    finally:
        store.close()


def test_crash_recovery_reopen(tmp_path):
    db = tmp_path / "h.db"
    store = HistoricalStore(db)
    try:
        store.insert_raw_event(make_event())
    finally:
        store.close()
    # reopen (simulates restart)
    store2 = HistoricalStore(db)
    try:
        assert store2.count_raw_events() == 1
        # reprocessing is idempotent
        assert store2.insert_raw_event(make_event()) is False
        assert store2.count_raw_events() == 1
    finally:
        store2.close()


def test_in_memory_store():
    store = HistoricalStore(":memory:")
    try:
        assert store.insert_raw_event(make_event()) is True
        assert store.count_raw_events() == 1
    finally:
        store.close()


def test_context_manager(tmp_path):
    with HistoricalStore(tmp_path / "h.db") as store:
        store.insert_raw_event(make_event())
        assert store.count_raw_events() == 1
