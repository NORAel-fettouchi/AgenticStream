"""Feature pipeline: reads from HistoricalStore, computes features, writes to features table."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from storage.sqlite_store import HistoricalStore
from ml.features import (
    FEATURE_VERSION,
    extract_features_for_event,
    extract_features_for_correlation,
    feature_id,
)

ENTITY_USGS = "usgs_event"
ENTITY_GDACS = "gdacs_event"
ENTITY_CORRELATION = "correlation"


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def compute_and_store(store: HistoricalStore, nearby_events: list[dict[str, Any]] | None = None) -> int:
    """Compute features for all stored raw events and correlations. Returns count written."""
    written = 0
    # raw events
    rows = store._db.execute("SELECT event_id, source, event_type, event_time, payload_json FROM raw_events").fetchall()
    all_events = []
    for r in rows:
        try:
            payload = json.loads(r["payload_json"])
        except Exception:
            payload = {}
        all_events.append({
            "event_id": r["event_id"],
            "source": r["source"],
            "event_type": r["event_type"],
            "event_time": r["event_time"],
            "payload": payload,
        })

    # Process each event exactly once (O(n) instead of O(n²)).
    for ev in all_events:
        feats = extract_features_for_event(ev, all_events)
        fid = feature_id(
            ENTITY_USGS if ev["source"] == "usgs" else ENTITY_GDACS,
            ev["event_id"],
            FEATURE_VERSION,
        )
        entity_type = ENTITY_USGS if ev["source"] == "usgs" else ENTITY_GDACS
        store.insert_feature(fid, entity_type, ev["event_id"], FEATURE_VERSION, json.dumps(feats))
        written += 1

    # correlations
    crow = store._db.execute("SELECT correlation_id, result_json FROM correlations").fetchall()
    for r in crow:
            try:
                result = json.loads(r["result_json"])
            except Exception:
                continue
            feats = extract_features_for_correlation(result)
            fid = feature_id(ENTITY_CORRELATION, r["correlation_id"], FEATURE_VERSION)
            store.insert_feature(fid, ENTITY_CORRELATION, r["correlation_id"], FEATURE_VERSION, json.dumps(feats))
            written += 1
    return written
