"""SQLite historical storage for AgenticStream (Phase 4.1).

Persists raw events from ``data.raw`` and correlation results from
``data.features``. Idempotent by primary key (``event_id`` /
``correlation_id``). WAL-enabled, single-writer safe.
"""

from __future__ import annotations

import json
import logging
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from ingestion.schemas.event import validate_event
from streaming.event_time import normalize_event_time

log = logging.getLogger("historical_store")

HISTORICAL_SCHEMA = """
CREATE TABLE IF NOT EXISTS raw_events (
    event_id         TEXT PRIMARY KEY,
    source           TEXT NOT NULL,
    event_type       TEXT NOT NULL,
    event_time       TEXT NOT NULL,
    event_time_ms    INTEGER NOT NULL,
    payload_json     TEXT NOT NULL,
    ingested_at      TEXT NOT NULL,
    kafka_partition  INTEGER,
    kafka_offset     INTEGER
);
CREATE INDEX IF NOT EXISTS idx_raw_events_source ON raw_events (source);
CREATE INDEX IF NOT EXISTS idx_raw_events_event_type ON raw_events (event_type);
CREATE INDEX IF NOT EXISTS idx_raw_events_event_time_ms ON raw_events (event_time_ms);

CREATE TABLE IF NOT EXISTS correlations (
    correlation_id   TEXT PRIMARY KEY,
    correlation_type TEXT NOT NULL,
    usgs_event_id    TEXT NOT NULL,
    gdacs_event_id   TEXT NOT NULL,
    status           TEXT NOT NULL,
    confidence_score REAL,
    distance_km      REAL,
    temporal_match   INTEGER NOT NULL,
    geographic_match  INTEGER NOT NULL,
    correlated_at    TEXT NOT NULL,
    result_json      TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_correlations_status ON correlations (status);

CREATE TABLE IF NOT EXISTS features (
    feature_id       TEXT PRIMARY KEY,
    entity_type      TEXT NOT NULL,
    entity_id        TEXT NOT NULL,
    feature_version  TEXT NOT NULL,
    feature_json     TEXT NOT NULL,
    computed_at      TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_features_entity_type ON features (entity_type);

CREATE TABLE IF NOT EXISTS predictions (
    prediction_id    TEXT PRIMARY KEY,
    model_version    TEXT NOT NULL,
    entity_type      TEXT NOT NULL,
    entity_id        TEXT NOT NULL,
    anomaly_score    REAL NOT NULL,
    is_anomaly       INTEGER NOT NULL,
    threshold        REAL,
    predicted_at     TEXT NOT NULL,
    feature_json     TEXT
);
CREATE INDEX IF NOT EXISTS idx_predictions_entity_type ON predictions (entity_type);
CREATE TABLE IF NOT EXISTS investigations (investigation_id TEXT PRIMARY KEY, trace_id TEXT NOT NULL, trigger_json TEXT, tools_json TEXT, result_json TEXT, confidence REAL, decision TEXT, requires_human INTEGER, created_at TEXT NOT NULL);
"""


class HistoricalStoreError(RuntimeError):
    """A historical store operation failed."""


class HistoricalStore:
    def __init__(self, path: str | Path, busy_timeout_ms: int = 5000) -> None:
        if isinstance(busy_timeout_ms, bool) or not isinstance(busy_timeout_ms, int) or busy_timeout_ms < 0:
            raise ValueError("busy_timeout_ms must be a non-negative integer")
        self.path = Path(path)
        if str(path) != ":memory:":
            self.path.parent.mkdir(parents=True, exist_ok=True)
        self.busy_timeout_ms = busy_timeout_ms
        self._closed = False
        self._connection: sqlite3.Connection | None = None
        try:
            self._connection = sqlite3.connect(
                str(path), timeout=busy_timeout_ms / 1000, isolation_level=None
            )
            self._connection.row_factory = sqlite3.Row
            self._connection.execute("PRAGMA journal_mode=WAL")
            self._connection.execute(f"PRAGMA busy_timeout={busy_timeout_ms}")
            self._connection.executescript(HISTORICAL_SCHEMA)
        except sqlite3.Error as exc:
            if self._connection is not None:
                self._connection.close()
                self._closed = True
            raise HistoricalStoreError(f"could not initialize historical store: {exc}") from exc

    def _ensure_open(self) -> None:
        if self._closed:
            raise HistoricalStoreError("historical store is closed")

    @property
    def _db(self) -> sqlite3.Connection:
        self._ensure_open()
        assert self._connection is not None
        return self._connection

    @contextmanager
    def _write_transaction(self) -> Iterator[sqlite3.Connection]:
        connection = self._db
        try:
            connection.execute("BEGIN IMMEDIATE")
            yield connection
            connection.commit()
        except sqlite3.Error as exc:
            if connection.in_transaction:
                connection.rollback()
            raise HistoricalStoreError(f"historical store write failed: {exc}") from exc
        except Exception:
            if connection.in_transaction:
                connection.rollback()
            raise

    @staticmethod
    def _utc_now() -> str:
        return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    def insert_raw_event(
        self,
        event: dict[str, Any],
        *,
        kafka_partition: int | None = None,
        kafka_offset: int | None = None,
    ) -> bool:
        try:
            validate_event(event)
        except Exception as exc:
            raise HistoricalStoreError(f"invalid event: {exc}") from exc
        try:
            normalized = normalize_event_time(event["event_time"])
        except Exception as exc:
            raise HistoricalStoreError(f"invalid event_time: {exc}") from exc
        ingested_at = self._utc_now()
        payload_json = json.dumps(event["payload"], ensure_ascii=False, allow_nan=False)
        with self._write_transaction() as connection:
            cursor = connection.execute(
                """
                INSERT OR IGNORE INTO raw_events (
                    event_id, source, event_type, event_time, event_time_ms,
                    payload_json, ingested_at, kafka_partition, kafka_offset
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event["event_id"],
                    event["source"],
                    event["event_type"],
                    normalized.utc_iso,
                    normalized.epoch_millis,
                    payload_json,
                    ingested_at,
                    kafka_partition,
                    kafka_offset,
                ),
            )
            return cursor.rowcount == 1

    def insert_correlation(self, result: dict[str, Any]) -> bool:
        required = ("correlation_id", "correlation_type", "usgs_event_id", "gdacs_event_id",
                    "status", "temporal_match", "geographic_match", "correlated_at")
        for field in required:
            if field not in result:
                raise HistoricalStoreError(f"missing field: {field}")
        result_json = json.dumps(result, ensure_ascii=False, allow_nan=False)
        with self._write_transaction() as connection:
            cursor = connection.execute(
                """
                INSERT OR IGNORE INTO correlations (
                    correlation_id, correlation_type, usgs_event_id, gdacs_event_id,
                    status, confidence_score, distance_km, temporal_match,
                    geographic_match, correlated_at, result_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    result["correlation_id"],
                    result["correlation_type"],
                    result["usgs_event_id"],
                    result["gdacs_event_id"],
                    result["status"],
                    result.get("confidence_score"),
                    result.get("distance_km"),
                    1 if result["temporal_match"] else 0,
                    1 if result["geographic_match"] else 0,
                    result["correlated_at"],
                    result_json,
                ),
            )
            return cursor.rowcount == 1

    def get_raw_event(self, event_id: str) -> dict[str, Any] | None:
        self._ensure_open()
        row = self._db.execute(
            "SELECT * FROM raw_events WHERE event_id = ?", (event_id,)
        ).fetchone()
        if row is None:
            return None
        return dict(row)

    def get_correlation(self, correlation_id: str) -> dict[str, Any] | None:
        self._ensure_open()
        row = self._db.execute(
            "SELECT * FROM correlations WHERE correlation_id = ?", (correlation_id,)
        ).fetchone()
        if row is None:
            return None
        return dict(row)

    def count_raw_events(self) -> int:
        self._ensure_open()
        return self._db.execute("SELECT COUNT(*) FROM raw_events").fetchone()[0]

    def count_correlations(self) -> int:
        self._ensure_open()
        return self._db.execute("SELECT COUNT(*) FROM correlations").fetchone()[0]

    def insert_feature(
        self,
        feature_id: str,
        entity_type: str,
        entity_id: str,
        feature_version: str,
        feature_json: str,
    ) -> bool:
        computed_at = self._utc_now()
        with self._write_transaction() as connection:
            cursor = connection.execute(
                """
                INSERT OR REPLACE INTO features (feature_id, entity_type, entity_id, feature_version, feature_json, computed_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (feature_id, entity_type, entity_id, feature_version, feature_json, computed_at),
            )
            return cursor.rowcount >= 1
        if not self._closed and self._connection is not None:
            self._connection.close()
            self._closed = True


    def get_features(self, feature_version=None):
        self._ensure_open()
        if feature_version is None:
            rows = self._db.execute("SELECT * FROM features").fetchall()
        else:
            rows = self._db.execute("SELECT * FROM features WHERE feature_version = ?", (feature_version,)).fetchall()
        return [dict(r) for r in rows]

    def get_feature_matrix(self, feature_version=None):
        import json
        rows = self.get_features(feature_version)
        feature_names = []
        matrix = []
        for r in rows:
            try:
                obj = json.loads(r["feature_json"])
            except Exception:
                continue
            if not feature_names:
                feature_names = list(obj.keys())
            vec = [float(obj.get(k, 0.0)) for k in feature_names]
            matrix.append(vec)
        return feature_names, matrix

    def insert_prediction(
        self,
        prediction_id,
        model_version,
        entity_type,
        entity_id,
        anomaly_score,
        is_anomaly,
        threshold=None,
        feature_json=None,
    ):
        predicted_at = self._utc_now()
        with self._write_transaction() as connection:
            cursor = connection.execute(
                "INSERT OR REPLACE INTO predictions (prediction_id, model_version, entity_type, entity_id, anomaly_score, is_anomaly, threshold, predicted_at, feature_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (prediction_id, model_version, entity_type, entity_id, float(anomaly_score), 1 if is_anomaly else 0, threshold, predicted_at, feature_json),
            )
            return cursor.rowcount >= 1

    def get_predictions(self, entity_type=None):
        self._ensure_open()
        if entity_type is None:
            rows = self._db.execute("SELECT * FROM predictions").fetchall()
        else:
            rows = self._db.execute("SELECT * FROM predictions WHERE entity_type = ?", (entity_type,)).fetchall()
        return [dict(r) for r in rows]


    def get_features(self, feature_version=None):
        self._ensure_open()
        if feature_version is None:
            rows = self._db.execute("SELECT * FROM features").fetchall()
        else:
            rows = self._db.execute("SELECT * FROM features WHERE feature_version = ?", (feature_version,)).fetchall()
        return [dict(r) for r in rows]

    def get_feature_matrix(self, feature_version=None):
        import json
        rows = self.get_features(feature_version)
        feature_names = []
        matrix = []
        for r in rows:
            try:
                obj = json.loads(r["feature_json"])
            except Exception:
                continue
            if not feature_names:
                feature_names = list(obj.keys())
            vec = [float(obj.get(k, 0.0)) for k in feature_names]
            matrix.append(vec)
        return feature_names, matrix

    def insert_prediction(
        self,
        prediction_id,
        model_version,
        entity_type,
        entity_id,
        anomaly_score,
        is_anomaly,
        threshold=None,
        feature_json=None,
    ):
        predicted_at = self._utc_now()
        with self._write_transaction() as connection:
            cursor = connection.execute(
                "INSERT OR REPLACE INTO predictions (prediction_id, model_version, entity_type, entity_id, anomaly_score, is_anomaly, threshold, predicted_at, feature_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (prediction_id, model_version, entity_type, entity_id, float(anomaly_score), 1 if is_anomaly else 0, threshold, predicted_at, feature_json),
            )
            return cursor.rowcount >= 1

    def get_predictions(self, entity_type=None):
        self._ensure_open()
        if entity_type is None:
            rows = self._db.execute("SELECT * FROM predictions").fetchall()
        else:
            rows = self._db.execute("SELECT * FROM predictions WHERE entity_type = ?", (entity_type,)).fetchall()
        return [dict(r) for r in rows]

    def insert_investigation(self, investigation_id, trace_id, trigger=None, tools=None, result=None, confidence=None, decision=None, requires_human=False):
        import json
        created_at = self._utc_now()
        with self._write_transaction() as connection:
            cursor = connection.execute(
                "INSERT OR REPLACE INTO investigations (investigation_id, trace_id, trigger_json, tools_json, result_json, confidence, decision, requires_human, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (investigation_id, trace_id, json.dumps(trigger) if trigger is not None else None, json.dumps(tools) if tools is not None else None, json.dumps(result) if result is not None else None, confidence, decision, 1 if requires_human else 0, created_at),
            )
            return cursor.rowcount >= 1

    def get_investigations(self):
        self._ensure_open()
        rows = self._db.execute("SELECT * FROM investigations").fetchall()
        return [dict(r) for r in rows]
    def close(self) -> None:
        if not self._closed and self._connection is not None:
            self._connection.close()
            self._closed = True

    def __enter__(self) -> "HistoricalStore":
        self._ensure_open()
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()
