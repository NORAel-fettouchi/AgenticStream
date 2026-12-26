# Phase 4.1 — Historical Storage (SQLite)

## Architecture

A lightweight Python consumer reads from Kafka topics `data.raw` and
`data.features` and persists events/correlations into a dedicated SQLite
database (`storage/data/agenticstream-historical.sqlite3`). The database
uses WAL mode and is independent of the Outbox database.

## Files

- `storage/sqlite_store.py` — `HistoricalStore` class: schema, insert, query, dedup.
- `storage/consumer.py` — Kafka consumer with manual offset commit.
- `tests/test_storage_sqlite.py` — 9 unit tests.

## Tables

`raw_events`, `correlations`, `features`, `predictions` (see plan §4.2).

## Idempotence

- `raw_events.event_id` PRIMARY KEY → `INSERT OR IGNORE`.
- `correlations.correlation_id` PRIMARY KEY → `INSERT OR IGNORE`.

## Crash recovery

Offsets committed only after SQLite transaction commit
(`enable.auto.commit = False`, `consumer.commit(message=..., asynchronous=False)`).
Reprocessing is harmless due to idempotence.

## Configuration

- `KAFKA_BOOTSTRAP_SERVERS` (default 127.0.0.1:9092)
- `--db` path override
- `--group` consumer group (default historical-storage)
- `--idle-timeout` for testing

## Launch

```
python -m storage.consumer --idle-timeout 10
```

## Tests

```
python -m pytest tests/test_storage_sqlite.py -q
```

9 passed.

## Limits

- Single-writer SQLite.
- No feature engineering or ML (Phase 4.2+).
- At-least-once, not exactly-once.
