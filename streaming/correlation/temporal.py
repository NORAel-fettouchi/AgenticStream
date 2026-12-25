"""Temporal compatibility for cross-source correlation.

USGS event_time is the earthquake origin time. GDACS event_time is a
notification/update/publication time and is NOT the hazard onset. When a GDACS
payload carries valid active_from / active_to bounds, those bounds are used for
temporal comparison. Missing or invalid intervals do not fall back to inventing
an occurrence time; the pair is rejected with an explicit reason.

All timestamps are normalized to UTC before comparison.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional

from streaming.event_time import EventTimeError, normalize_event_time


class TemporalError(ValueError):
    """A temporal value is missing, malformed, or cannot be compared."""


@dataclass(frozen=True)
class ActiveInterval:
    """Validated GDACS active interval in UTC epoch milliseconds."""

    active_from_ms: int
    active_to_ms: int

    def __post_init__(self) -> None:
        if self.active_from_ms > self.active_to_ms:
            raise TemporalError(
                "active_from must not be after active_to"
            )


def _parse_to_epoch_ms(value: object, field_name: str) -> int:
    """Parse an ISO 8601 timestamp to UTC epoch milliseconds."""
    if not isinstance(value, str) or not value.strip():
        raise TemporalError(f"{field_name} must be a non-empty ISO 8601 string")
    try:
        normalized = normalize_event_time(value)
    except EventTimeError as exc:
        raise TemporalError(str(exc)) from exc
    return normalized.epoch_millis


def extract_active_interval(
    payload: dict,
) -> Optional[ActiveInterval]:
    """Extract a valid GDACS active interval, or None when unavailable/invalid.

    Fields read: payload.active_from, payload.active_to. Both must be present
    and parseable; active_from must not be after active_to.
    """
    raw_from = payload.get("active_from")
    raw_to = payload.get("active_to")
    if raw_from is None or raw_to is None:
        return None
    try:
        from_ms = _parse_to_epoch_ms(raw_from, "gdacs.payload.active_from")
        to_ms = _parse_to_epoch_ms(raw_to, "gdacs.payload.active_to")
    except TemporalError:
        return None
    try:
        return ActiveInterval(active_from_ms=from_ms, active_to_ms=to_ms)
    except TemporalError:
        return None


def parse_event_time_ms(event: dict, field_name: str = "event_time") -> int:
    """Parse a normalized event's event_time to UTC epoch milliseconds."""
    raw = event.get(field_name)
    if not isinstance(raw, str) or not raw.strip():
        raise TemporalError(f"{field_name} must be a non-empty ISO 8601 string")
    return _parse_to_epoch_ms(raw, field_name)


def is_temporally_compatible(
    usgs_event_time_ms: int,
    interval: ActiveInterval | None,
    tolerance_seconds: int = 0,
) -> bool:
    """Return True when the USGS origin time falls within the GDACS interval.

    The interval is extended by tolerance_seconds on both ends. When no valid
    interval exists, returns False (no invented occurrence time).
    """
    if interval is None:
        return False
    tolerance_ms = tolerance_seconds * 1_000
    lower = interval.active_from_ms - tolerance_ms
    upper = interval.active_to_ms + tolerance_ms
    return lower <= usgs_event_time_ms <= upper


def temporal_overlap_seconds(
    usgs_event_time_ms: int,
    interval: ActiveInterval | None,
) -> Optional[int]:
    """Signed seconds from the USGS event time to the nearest interval bound.

    Negative when the event is before the interval, positive when after, zero
    when inside. None when no interval is available.
    """
    if interval is None:
        return None
    if interval.active_from_ms <= usgs_event_time_ms <= interval.active_to_ms:
        return 0
    if usgs_event_time_ms < interval.active_from_ms:
        return usgs_event_time_ms - interval.active_from_ms
    return usgs_event_time_ms - interval.active_to_ms
