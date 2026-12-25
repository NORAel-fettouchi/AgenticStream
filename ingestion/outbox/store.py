"""SQLite persistence and recovery operations for the Kafka outbox."""

from __future__ import annotations

import json
import logging
import math
import sqlite3
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from ingestion.schemas.event import (
    EventValidationError,
    serialize_event,
    validate_event,
)

log = logging.getLogger("sqlite_outbox")

SCHEMA = """
CREATE TABLE IF NOT EXISTS outbox_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    source TEXT NOT NULL,
    logical_event_id TEXT NOT NULL,
    version_fingerprint TEXT NOT NULL,
    event_json TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'PUBLISHED')),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at REAL NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TEXT NOT NULL,
    published_at TEXT,
    kafka_topic TEXT,
    kafka_partition INTEGER,
    kafka_offset INTEGER,
    UNIQUE (source, logical_event_id, version_fingerprint)
);
CREATE INDEX IF NOT EXISTS idx_outbox_pending_due
    ON outbox_events (status, next_attempt_at, id);
"""


class OutboxError(RuntimeError):
    """An outbox operation failed or persisted data is invalid."""


class OutboxIdentityConflict(OutboxError):
    """An event ID and its logical version identity do not agree."""


@dataclass(frozen=True)
class OutboxRecord:
    """An event ready for dispatch and its durable retry metadata."""

    event_id: str
    source: str
    logical_event_id: str
    version_fingerprint: str
    event: dict[str, Any]
    attempts: int
    created_at: str


class OutboxStore:
    """Persist validated event versions in a WAL-enabled SQLite database."""

    def __init__(
        self,
        path: str | Path,
        busy_timeout_ms: int = 5000,
    ) -> None:
        if (
            isinstance(busy_timeout_ms, bool)
            or not isinstance(busy_timeout_ms, int)
            or busy_timeout_ms < 0
        ):
            raise ValueError("busy_timeout_ms must be a non-negative integer")
        self.path = Path(path)
        if str(path) != ":memory:":
            self.path.parent.mkdir(parents=True, exist_ok=True)
        self.busy_timeout_ms = busy_timeout_ms
        self._closed = False
        self._connection: sqlite3.Connection | None = None
        try:
            self._connection = sqlite3.connect(
                str(path),
                timeout=busy_timeout_ms / 1000,
                isolation_level=None,
            )
            self._connection.row_factory = sqlite3.Row
            self._connection.execute("PRAGMA journal_mode=WAL")
            self._connection.execute(
                f"PRAGMA busy_timeout={busy_timeout_ms}"
            )
            self._connection.executescript(SCHEMA)
        except sqlite3.Error as exc:
            if self._connection is not None:
                self._connection.close()
                self._closed = True
            raise OutboxError(f"could not initialize SQLite outbox: {exc}") from exc

    def _ensure_open(self) -> None:
        if self._closed:
            raise OutboxError("outbox store is closed")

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
            raise OutboxError(f"SQLite outbox write failed: {exc}") from exc
        except Exception:
            if connection.in_transaction:
                connection.rollback()
            raise

    @staticmethod
    def _event_identity(
        event: dict[str, Any],
    ) -> tuple[str, str, str, str]:
        try:
            validate_event(event)
            source = event["source"]
            event_id = event["event_id"]
            logical_event_id = event["payload"]["logical_event_id"]
            version_fingerprint = event["payload"]["version_fingerprint"]
        except (EventValidationError, KeyError, TypeError) as exc:
            raise OutboxError(
                "event must be valid and contain source, event_id, "
                "payload.logical_event_id and payload.version_fingerprint"
            ) from exc

        identities = (source, event_id, logical_event_id, version_fingerprint)
        if any(not isinstance(value, str) or not value.strip() for value in identities):
            raise OutboxError("outbox event identity fields must be non-empty strings")
        return source, event_id, logical_event_id, version_fingerprint

    def enqueue(self, event: dict[str, Any]) -> bool:
        """Insert an event as PENDING; return False for an identical version."""
        source, event_id, logical_event_id, version_fingerprint = (
            self._event_identity(event)
        )
        try:
            event_json = serialize_event(event).decode("utf-8")
        except EventValidationError as exc:
            raise OutboxError(f"event cannot be serialized: {exc}") from exc
        created_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

        with self._write_transaction() as connection:
            cursor = connection.execute(
                """
                INSERT OR IGNORE INTO outbox_events (
                    event_id, source, logical_event_id, version_fingerprint,
                    event_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    event_id,
                    source,
                    logical_event_id,
                    version_fingerprint,
                    event_json,
                    created_at,
                ),
            )
            if cursor.rowcount == 1:
                return True

            rows = connection.execute(
                """
                SELECT event_id, source, logical_event_id, version_fingerprint
                FROM outbox_events
                WHERE event_id = ?
                   OR (
                       source = ?
                       AND logical_event_id = ?
                       AND version_fingerprint = ?
                   )
                """,
                (event_id, source, logical_event_id, version_fingerprint),
            ).fetchall()
            if len(rows) == 1 and (
                rows[0]["event_id"],
                rows[0]["source"],
                rows[0]["logical_event_id"],
                rows[0]["version_fingerprint"],
            ) == (event_id, source, logical_event_id, version_fingerprint):
                return False
            raise OutboxIdentityConflict(
                "event identity conflicts with an existing outbox version"
            )

    def fetch_pending(
        self,
        limit: int = 100,
        *,
        now: float | None = None,
    ) -> list[OutboxRecord]:
        """Return due PENDING events in stable insertion order."""
        self._ensure_open()
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise ValueError("limit must be a positive integer")
        current_time = time.time() if now is None else now
        try:
            rows = self._db.execute(
                """
                SELECT event_id, source, logical_event_id, version_fingerprint,
                       event_json, attempts, created_at
                FROM outbox_events
                WHERE status = 'PENDING' AND next_attempt_at <= ?
                ORDER BY id
                LIMIT ?
                """,
                (current_time, limit),
            ).fetchall()
        except sqlite3.Error as exc:
            raise OutboxError(f"could not read pending outbox events: {exc}") from exc

        records: list[OutboxRecord] = []
        for row in rows:
            try:
                event = json.loads(row["event_json"])
                validate_event(event)
            except (ValueError, TypeError, EventValidationError) as exc:
                raise OutboxError(
                    f"persisted event {row['event_id']} is invalid"
                ) from exc
            records.append(
                OutboxRecord(
                    event_id=row["event_id"],
                    source=row["source"],
                    logical_event_id=row["logical_event_id"],
                    version_fingerprint=row["version_fingerprint"],
                    event=event,
                    attempts=row["attempts"],
                    created_at=row["created_at"],
                )
            )
        return records

    def mark_published(
        self,
        event_id: str,
        *,
        topic: str,
        partition: int,
        offset: int,
    ) -> bool:
        """Mark PUBLISHED only after Kafka confirms delivery."""
        published_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        with self._write_transaction() as connection:
            cursor = connection.execute(
                """
                UPDATE outbox_events
                SET status = 'PUBLISHED',
                    published_at = ?,
                    kafka_topic = ?,
                    kafka_partition = ?,
                    kafka_offset = ?,
                    last_error = NULL
                WHERE event_id = ? AND status = 'PENDING'
                """,
                (published_at, topic, partition, offset, event_id),
            )
            return cursor.rowcount == 1

    def schedule_retry(
        self,
        event_id: str,
        error: str,
        delay_seconds: float,
        *,
        now: float | None = None,
    ) -> int:
        """Keep an event PENDING and persist its retry count and due time."""
        if (
            isinstance(delay_seconds, bool)
            or not isinstance(delay_seconds, (int, float))
            or not math.isfinite(delay_seconds)
            or delay_seconds < 0
        ):
            raise ValueError("delay_seconds must be finite and non-negative")
        current_time = time.time() if now is None else now
        safe_error = str(error)[:1000]
        with self._write_transaction() as connection:
            cursor = connection.execute(
                """
                UPDATE outbox_events
                SET attempts = attempts + 1,
                    next_attempt_at = ?,
                    last_error = ?
                WHERE event_id = ? AND status = 'PENDING'
                """,
                (current_time + delay_seconds, safe_error, event_id),
            )
            if cursor.rowcount != 1:
                raise OutboxError(
                    f"pending outbox event was not found: {event_id}"
                )
            row = connection.execute(
                "SELECT attempts FROM outbox_events WHERE event_id = ?",
                (event_id,),
            ).fetchone()
            return row["attempts"]

    def seconds_until_next_attempt(self, *, now: float | None = None) -> float | None:
        """Return the delay until the earliest pending retry, if any."""
        self._ensure_open()
        current_time = time.time() if now is None else now
        try:
            row = self._db.execute(
                """
                SELECT MIN(next_attempt_at) AS next_attempt_at
                FROM outbox_events
                WHERE status = 'PENDING'
                """
            ).fetchone()
        except sqlite3.Error as exc:
            raise OutboxError(f"could not inspect outbox retry schedule: {exc}") from exc
        if row is None or row["next_attempt_at"] is None:
            return None
        return max(0.0, row["next_attempt_at"] - current_time)

    def status_counts(self) -> dict[str, int]:
        """Return the durable count of events by status."""
        self._ensure_open()
        try:
            rows = self._db.execute(
                "SELECT status, COUNT(*) AS count FROM outbox_events GROUP BY status"
            ).fetchall()
        except sqlite3.Error as exc:
            raise OutboxError(f"could not count outbox events: {exc}") from exc
        return {row["status"]: row["count"] for row in rows}

    def close(self) -> None:
        """Close the SQLite connection."""
        if not self._closed and self._connection is not None:
            self._connection.close()
            self._closed = True

    def __enter__(self) -> OutboxStore:
        self._ensure_open()
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()
