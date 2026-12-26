
"""Normalize ISO 8601 event times for Flink timestamp assignment."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone


class EventTimeError(ValueError):
    """The event time is invalid or does not identify an absolute instant."""


@dataclass(frozen=True)
class NormalizedEventTime:
    original: str
    utc_iso: str
    epoch_millis: int


def normalize_event_time(value: str) -> NormalizedEventTime:
    """Return an aware ISO 8601 timestamp normalized to UTC and epoch millis."""
    if not isinstance(value, str) or not value.strip():
        raise EventTimeError(
            "event_time must be a non-empty ISO 8601 string"
        )

    parse_value = (
        value[:-1] + "+00:00"
        if value.endswith("Z")
        else value
    )

    try:
        parsed = datetime.fromisoformat(parse_value)
    except ValueError as exc:
        raise EventTimeError(
            "event_time must be a valid ISO 8601 timestamp"
        ) from exc

    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise EventTimeError(
            "event_time must include a timezone"
        )

    try:
        utc_value = parsed.astimezone(timezone.utc)
    except (OverflowError, ValueError) as exc:
        raise EventTimeError(
            "event_time cannot be represented as a UTC timestamp"
        ) from exc

    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    elapsed = utc_value - epoch

    epoch_millis = (
        elapsed.days * 86_400_000
        + elapsed.seconds * 1_000
        + elapsed.microseconds // 1_000
    )

    return NormalizedEventTime(
        original=value,
        utc_iso=utc_value.isoformat().replace("+00:00", "Z"),
        epoch_millis=epoch_millis,
    )


def epoch_millis_from_record(
    record: str,
    _record_timestamp: int = 0,
) -> int:
    """Extract the assigned Flink timestamp from a normalized record JSON."""
    return int(
        json.loads(record)["event_time"]["epoch_millis"]
    )
