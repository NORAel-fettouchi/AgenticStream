"""Parse Kafka JSON values using AgenticStream's existing common event schema."""

from __future__ import annotations

import hashlib
import json
from typing import Any

from ingestion.schemas.event import (
    EventValidationError,
    deserialize_event,
    serialize_event,
)
from streaming.event_time import EventTimeError, normalize_event_time

SUPPORTED_SOURCES = ("usgs", "gdacs", "open_meteo")
VALID_EVENT = "valid"
REJECTED_EVENT = "rejected"
REJECTED_PREVIEW_LENGTH = 256


class EventParseError(ValueError):
    """A Kafka value is not a supported, valid AgenticStream event."""


def _as_bytes(raw: str | bytes) -> bytes:
    if isinstance(raw, bytes):
        return raw
    if isinstance(raw, str):
        try:
            return raw.encode("utf-8")
        except UnicodeError as exc:
            raise EventParseError(f"Kafka value is not valid UTF-8 text: {exc}") from exc
    raise EventParseError("Kafka value must be UTF-8 text or bytes")


def parse_event(raw: str | bytes) -> dict[str, Any]:
    """Decode and validate one event without changing its fields or payload."""
    value = _as_bytes(raw)
    try:
        event = deserialize_event(value)
        # Reuse the producer-side serialization check to reject non-finite JSON
        # numbers that Python's decoder can otherwise represent as infinity.
        serialize_event(event)
    except EventValidationError as exc:
        raise EventParseError(str(exc)) from exc

    source = event["source"]
    if source not in SUPPORTED_SOURCES:
        supported = ", ".join(SUPPORTED_SOURCES)
        raise EventParseError(
            f"unsupported source {source!r}; expected one of: {supported}"
        )
    return event


def _raw_details(raw: Any) -> tuple[bytes, str]:
    if isinstance(raw, bytes):
        return raw, raw.decode("utf-8", errors="replace")
    if isinstance(raw, str):
        return raw.encode("utf-8", errors="replace"), raw
    preview = repr(raw)
    return preview.encode("utf-8", errors="replace"), preview


def _rejected_record(raw: Any, reason: str) -> str:
    raw_bytes, preview = _raw_details(raw)
    rejected = {
        "reason": reason,
        "raw_sha256": hashlib.sha256(raw_bytes).hexdigest(),
        "raw_length_bytes": len(raw_bytes),
        "raw_preview": preview[:REJECTED_PREVIEW_LENGTH],
    }
    return json.dumps(rejected, ensure_ascii=True, allow_nan=False)


def parse_event_record(raw: Any) -> tuple[str, str]:
    """Return a tagged JSON result so invalid values can be routed separately."""
    try:
        event = parse_event(raw)
    except EventParseError as exc:
        return REJECTED_EVENT, _rejected_record(raw, str(exc))

    return (
        VALID_EVENT,
        json.dumps(
            event,
            ensure_ascii=True,
            allow_nan=False,
            separators=(",", ":"),
        ),
    )


def parse_event_time_record(raw: Any) -> tuple[str, str]:
    """Validate an event and add UTC/epoch time metadata without altering it."""
    try:
        event = parse_event(raw)
        normalized = normalize_event_time(event["event_time"])
    except (EventParseError, EventTimeError) as exc:
        return REJECTED_EVENT, _rejected_record(raw, str(exc))

    result = {
        "event": event,
        "event_time": {
            "original": normalized.original,
            "utc": normalized.utc_iso,
            "epoch_millis": normalized.epoch_millis,
        },
    }
    return (
        VALID_EVENT,
        json.dumps(result, ensure_ascii=True, allow_nan=False, separators=(",", ":")),
    )
