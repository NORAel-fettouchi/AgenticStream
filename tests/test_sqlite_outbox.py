import json
from datetime import datetime, timezone

import pytest

from ingestion.config import (
    DEFAULT_OUTBOX_PATH,
    outbox_busy_timeout_ms,
    outbox_database_path,
)
from ingestion.outbox.dispatcher import (
    DispatcherAlreadyRunningError,
    OutboxDispatcher,
)
from ingestion.outbox.store import (
    OutboxError,
    OutboxIdentityConflict,
    OutboxStore,
)
from ingestion.producers.sample_producer import DeliveryError


def make_event(
    *,
    event_id="usgs:quake-1:version-a",
    logical_event_id="usgs:quake-1",
    fingerprint="version-a",
    retrieved_at="2026-12-25T00:00:00Z",
):
    return {
        "event_id": event_id,
        "source": "usgs",
        "event_type": "earthquake_observed",
        "event_time": "2026-12-24T23:00:00Z",
        "payload": {
            "logical_event_id": logical_event_id,
            "version_fingerprint": fingerprint,
            "retrieved_at": retrieved_at,
        },
    }


class FakeMessage:
    def topic(self):
        return "data.raw"

    def partition(self):
        return 2

    def offset(self):
        return 17


class FakePublisher:
    def __init__(self, *outcomes):
        self.outcomes = list(outcomes)
        self.published = []

    def publish(self, event):
        self.published.append(event)
        outcome = self.outcomes.pop(0) if self.outcomes else None
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome or FakeMessage()


def make_store(path):
    return OutboxStore(path, busy_timeout_ms=2500)


def make_dispatcher(store, publisher, **kwargs):
    dispatcher = OutboxDispatcher(store, publisher, **kwargs)
    dispatcher.acquire_lock()
    return dispatcher


def test_outbox_path_and_busy_timeout_are_configurable(monkeypatch, tmp_path):
    monkeypatch.delenv("AGENTICSTREAM_OUTBOX_PATH", raising=False)
    monkeypatch.delenv("OUTBOX_BUSY_TIMEOUT_MS", raising=False)
    assert outbox_database_path() == DEFAULT_OUTBOX_PATH
    assert outbox_busy_timeout_ms() == 5000

    custom_path = tmp_path / "custom.sqlite3"
    monkeypatch.setenv("AGENTICSTREAM_OUTBOX_PATH", str(custom_path))
    monkeypatch.setenv("OUTBOX_BUSY_TIMEOUT_MS", "1250")
    assert outbox_database_path() == custom_path
    assert outbox_busy_timeout_ms() == 1250


def test_invalid_busy_timeout_is_rejected(monkeypatch):
    monkeypatch.setenv("OUTBOX_BUSY_TIMEOUT_MS", "not-an-integer")
    with pytest.raises(ValueError, match="OUTBOX_BUSY_TIMEOUT_MS"):
        outbox_busy_timeout_ms()

    monkeypatch.setenv("OUTBOX_BUSY_TIMEOUT_MS", "-1")
    with pytest.raises(ValueError, match="non-negative"):
        outbox_busy_timeout_ms()


def test_enqueue_persists_validated_event_and_uses_wal(tmp_path):
    path = tmp_path / "outbox.sqlite3"
    store = make_store(path)
    event = make_event()

    assert store.enqueue(event) is True
    assert store.status_counts() == {"PENDING": 1}
    assert store._connection.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    assert store._connection.execute("PRAGMA busy_timeout").fetchone()[0] == 2500
    record = store.fetch_pending()[0]
    assert record.event == event
    assert record.event_id == event["event_id"]

    store.close()
    reopened = make_store(path)
    try:
        assert reopened.fetch_pending()[0].event == event
    finally:
        reopened.close()


def test_duplicate_insert_is_idempotent_even_after_publication(tmp_path):
    store = make_store(tmp_path / "outbox.sqlite3")
    try:
        event = make_event()
        assert store.enqueue(event) is True
        assert store.enqueue({**event, "payload": {**event["payload"], "retrieved_at": "later"}}) is False

        record = store.fetch_pending()[0]
        assert store.mark_published(
            record.event_id,
            topic="data.raw",
            partition=1,
            offset=2,
        )
        assert store.enqueue(event) is False
        assert store.status_counts() == {"PUBLISHED": 1}
    finally:
        store.close()


def test_conflicting_event_id_or_version_identity_is_rejected(tmp_path):
    store = make_store(tmp_path / "outbox.sqlite3")
    try:
        store.enqueue(make_event())
        with pytest.raises(OutboxIdentityConflict):
            store.enqueue(
                make_event(
                    event_id="different-event-id",
                    logical_event_id="usgs:quake-1",
                    fingerprint="version-a",
                )
            )
        with pytest.raises(OutboxIdentityConflict):
            store.enqueue(
                make_event(
                    event_id="usgs:quake-1:version-a",
                    logical_event_id="usgs:quake-2",
                    fingerprint="version-b",
                )
            )
    finally:
        store.close()


def test_fetch_pending_is_stable_and_returns_only_due_records(tmp_path):
    store = make_store(tmp_path / "outbox.sqlite3")
    try:
        store.enqueue(make_event(event_id="first"))
        store.enqueue(
            make_event(
                event_id="second",
                logical_event_id="usgs:quake-2",
                fingerprint="version-b",
            )
        )
        store.schedule_retry("first", "temporary", 20, now=100)

        assert [row.event_id for row in store.fetch_pending(now=110)] == ["second"]
        assert [row.event_id for row in store.fetch_pending(now=120)] == [
            "first",
            "second",
        ]
    finally:
        store.close()


def test_dispatch_success_marks_published_after_ack_and_keeps_body(tmp_path):
    store = make_store(tmp_path / "outbox.sqlite3")
    publisher = FakePublisher()
    dispatcher = make_dispatcher(store, publisher)
    try:
        event = make_event()
        store.enqueue(event)

        result = dispatcher.dispatch_pending()

        assert result["published"] == 1
        assert result["failed"] == 0
        assert store.status_counts() == {"PUBLISHED": 1}
        row = store._connection.execute(
            """
            SELECT event_json, kafka_topic, kafka_partition, kafka_offset,
                   published_at
            FROM outbox_events WHERE event_id = ?
            """,
            (event["event_id"],),
        ).fetchone()
        assert json.loads(row["event_json"]) == event
        assert (row["kafka_topic"], row["kafka_partition"], row["kafka_offset"]) == (
            "data.raw",
            2,
            17,
        )
        assert row["published_at"]
    finally:
        dispatcher.close()
        store.close()


def test_dispatcher_drains_due_rows_in_bounded_batches(tmp_path):
    store = make_store(tmp_path / "outbox.sqlite3")
    publisher = FakePublisher()
    dispatcher = make_dispatcher(store, publisher, batch_size=2)
    try:
        events = [
            make_event(
                event_id=f"event-{index}",
                logical_event_id=f"logical-{index}",
                fingerprint=f"fingerprint-{index}",
            )
            for index in range(3)
        ]
        for event in events:
            store.enqueue(event)

        result = dispatcher.dispatch_pending()

        assert result["attempted"] == 3
        assert result["published"] == 3
        assert len(publisher.published) == 3
        assert store.status_counts() == {"PUBLISHED": 3}
    finally:
        dispatcher.close()
        store.close()


def test_kafka_failure_keeps_event_pending_and_schedules_retry(tmp_path):
    store = make_store(tmp_path / "outbox.sqlite3")
    publisher = FakePublisher(DeliveryError("broker unavailable"))
    dispatcher = make_dispatcher(
        store,
        publisher,
        retry_base_seconds=4,
        retry_max_seconds=16,
        random_source=lambda: 0,
        clock=lambda: 100,
    )
    try:
        event = make_event()
        store.enqueue(event)

        result = dispatcher.dispatch_pending()

        assert result["failed"] == 1
        assert store.status_counts() == {"PENDING": 1}
        row = store._connection.execute(
            "SELECT attempts, next_attempt_at, last_error, event_json "
            "FROM outbox_events WHERE event_id = ?",
            (event["event_id"],),
        ).fetchone()
        assert row["attempts"] == 1
        assert row["next_attempt_at"] == 102
        assert "broker unavailable" in row["last_error"]
        assert json.loads(row["event_json"]) == event
        assert store.fetch_pending(now=101) == []
        assert store.seconds_until_next_attempt(now=100) == 2
    finally:
        dispatcher.close()
        store.close()


def test_due_event_is_retried_and_persisted_attempt_count_increments(tmp_path):
    now = [100.0]
    store = make_store(tmp_path / "outbox.sqlite3")
    publisher = FakePublisher(
        DeliveryError("temporary failure"),
        FakeMessage(),
    )
    dispatcher = make_dispatcher(
        store,
        publisher,
        retry_base_seconds=2,
        retry_max_seconds=8,
        random_source=lambda: 1,
        clock=lambda: now[0],
    )
    try:
        event = make_event()
        store.enqueue(event)

        assert dispatcher.dispatch_pending()["failed"] == 1
        now[0] = 102
        result = dispatcher.dispatch_pending()

        assert result["published"] == 1
        assert store.status_counts() == {"PUBLISHED": 1}
        row = store._connection.execute(
            "SELECT attempts FROM outbox_events WHERE event_id = ?",
            (event["event_id"],),
        ).fetchone()
        assert row["attempts"] == 1
        assert len(publisher.published) == 2
    finally:
        dispatcher.close()
        store.close()


def test_restart_recovers_pending_rows_and_single_dispatcher_lock(tmp_path):
    path = tmp_path / "outbox.sqlite3"
    first_store = make_store(path)
    first_store.enqueue(make_event())
    first_dispatcher = make_dispatcher(first_store, FakePublisher())
    competing_store = make_store(path)
    competing_dispatcher = OutboxDispatcher(competing_store, FakePublisher())
    try:
        with pytest.raises(DispatcherAlreadyRunningError):
            competing_dispatcher.acquire_lock()
    finally:
        first_dispatcher.close()
        first_store.close()
        competing_dispatcher.close()
        competing_store.close()

    restarted_store = make_store(path)
    publisher = FakePublisher()
    restarted_dispatcher = make_dispatcher(restarted_store, publisher)
    try:
        assert restarted_dispatcher.dispatch_pending()["published"] == 1
        assert len(publisher.published) == 1
        assert restarted_store.status_counts() == {"PUBLISHED": 1}
    finally:
        restarted_dispatcher.close()
        restarted_store.close()


def test_bad_event_is_not_inserted(tmp_path):
    store = make_store(tmp_path / "outbox.sqlite3")
    try:
        with pytest.raises(OutboxError, match="payload.logical_event_id"):
            store.enqueue(
                {
                    "event_id": "missing-identities",
                    "source": "test",
                    "event_type": "test",
                    "event_time": "2026-12-24T23:00:00Z",
                    "payload": {},
                }
            )
        assert store.status_counts() == {}
    finally:
        store.close()


def test_insert_uses_utc_created_timestamp(tmp_path):
    store = make_store(tmp_path / "outbox.sqlite3")
    try:
        store.enqueue(make_event())
        created_at = store.fetch_pending()[0].created_at
        parsed = datetime.fromisoformat(created_at.replace("Z", "+00:00"))
        assert parsed.utcoffset().total_seconds() == 0
    finally:
        store.close()
