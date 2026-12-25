"""Source-specific USGS event-time window helpers."""

from __future__ import annotations

import hashlib
import json
import math
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Mapping

USGS_ROUTE = "usgs"
OTHER_SOURCE_ROUTE = "other"
REJECTED_ROUTE = "rejected"
DEFAULT_OUT_OF_ORDER_SECONDS = 300
DEFAULT_IDLE_TIMEOUT_SECONDS = 120
DEFAULT_WINDOW_MINUTES = 5
DEFAULT_GEO_CELL_DEGREES = 1.0
_REJECTED_PREVIEW_LENGTH = 256


class UsgsWindowError(ValueError):
    """A USGS event cannot be safely assigned to a geographic window."""


@dataclass(frozen=True)
class UsgsEventWindowSettings:
    out_of_order_seconds: int = DEFAULT_OUT_OF_ORDER_SECONDS
    idle_timeout_seconds: int = DEFAULT_IDLE_TIMEOUT_SECONDS
    window_minutes: int = DEFAULT_WINDOW_MINUTES
    geo_cell_degrees: float = DEFAULT_GEO_CELL_DEGREES

    def __post_init__(self) -> None:
        if (
            isinstance(self.out_of_order_seconds, bool)
            or not isinstance(self.out_of_order_seconds, int)
            or self.out_of_order_seconds < 0
        ):
            raise ValueError("out_of_order_seconds must be a non-negative integer")
        if (
            isinstance(self.idle_timeout_seconds, bool)
            or not isinstance(self.idle_timeout_seconds, int)
            or self.idle_timeout_seconds <= 0
        ):
            raise ValueError("idle_timeout_seconds must be a positive integer")
        if (
            isinstance(self.window_minutes, bool)
            or not isinstance(self.window_minutes, int)
            or self.window_minutes <= 0
        ):
            raise ValueError("window_minutes must be a positive integer")
        if (
            isinstance(self.geo_cell_degrees, bool)
            or not isinstance(self.geo_cell_degrees, (int, float))
        ):
            raise ValueError("geo_cell_degrees must be finite and in (0, 180]")
        try:
            cell_degrees = float(self.geo_cell_degrees)
        except (OverflowError, TypeError, ValueError) as exc:
            raise ValueError(
                "geo_cell_degrees must be finite and in (0, 180]"
            ) from exc
        if (
            isinstance(self.geo_cell_degrees, bool)
            or not math.isfinite(cell_degrees)
            or not 0 < cell_degrees <= 180
        ):
            raise ValueError("geo_cell_degrees must be finite and in (0, 180]")


def load_usgs_window_settings(
    environ: Mapping[str, str] | None = None,
) -> UsgsEventWindowSettings:
    """Read validated event-time settings from the environment."""
    values = os.environ if environ is None else environ

    def read_integer(name: str, default: int) -> int:
        raw = values.get(name)
        if raw is None:
            return default
        try:
            return int(raw)
        except ValueError as exc:
            raise ValueError(f"{name} must be an integer") from exc

    raw_cell = values.get(
        "USGS_GEO_CELL_DEGREES",
        str(DEFAULT_GEO_CELL_DEGREES),
    )
    try:
        cell_degrees = float(raw_cell)
    except ValueError as exc:
        raise ValueError("USGS_GEO_CELL_DEGREES must be numeric") from exc

    return UsgsEventWindowSettings(
        out_of_order_seconds=read_integer(
            "USGS_OUT_OF_ORDER_SECONDS",
            DEFAULT_OUT_OF_ORDER_SECONDS,
        ),
        idle_timeout_seconds=read_integer(
            "USGS_IDLE_TIMEOUT_SECONDS",
            DEFAULT_IDLE_TIMEOUT_SECONDS,
        ),
        window_minutes=read_integer(
            "USGS_WINDOW_MINUTES",
            DEFAULT_WINDOW_MINUTES,
        ),
        geo_cell_degrees=cell_degrees,
    )


def watermark_for_max_timestamp_ms(
    max_timestamp_ms: int,
    out_of_order_seconds: int = DEFAULT_OUT_OF_ORDER_SECONDS,
) -> int:
    """Return the bounded-out-of-orderness watermark candidate in milliseconds."""
    if isinstance(max_timestamp_ms, bool) or not isinstance(max_timestamp_ms, int):
        raise ValueError("max_timestamp_ms must be an integer")
    if (
        isinstance(out_of_order_seconds, bool)
        or not isinstance(out_of_order_seconds, int)
        or out_of_order_seconds < 0
    ):
        raise ValueError("out_of_order_seconds must be a non-negative integer")
    return max_timestamp_ms - out_of_order_seconds * 1_000 - 1


def window_bounds_ms(
    event_timestamp_ms: int,
    window_minutes: int = DEFAULT_WINDOW_MINUTES,
) -> tuple[int, int]:
    """Return the UTC-epoch-aligned, half-open tumbling window bounds."""
    if isinstance(event_timestamp_ms, bool) or not isinstance(event_timestamp_ms, int):
        raise ValueError("event_timestamp_ms must be an integer")
    if (
        isinstance(window_minutes, bool)
        or not isinstance(window_minutes, int)
        or window_minutes <= 0
    ):
        raise ValueError("window_minutes must be a positive integer")
    window_size_ms = window_minutes * 60_000
    start_ms = event_timestamp_ms // window_size_ms * window_size_ms
    return start_ms, start_ms + window_size_ms


def is_window_late(
    watermark_ms: int,
    window_end_ms: int,
) -> bool:
    """Apply Flink's zero-allowed-lateness window-closing boundary."""
    if isinstance(watermark_ms, bool) or not isinstance(watermark_ms, int):
        raise ValueError("watermark_ms must be an integer")
    if isinstance(window_end_ms, bool) or not isinstance(window_end_ms, int):
        raise ValueError("window_end_ms must be an integer")
    return watermark_ms >= window_end_ms - 1


def usgs_zone_id(
    latitude: object,
    longitude: object,
    cell_degrees: float = DEFAULT_GEO_CELL_DEGREES,
) -> str:
    """Map WGS84 coordinates to a coarse, degree-based grid cell."""
    for name, value, lower, upper in (
        ("latitude", latitude, -90.0, 90.0),
        ("longitude", longitude, -180.0, 180.0),
    ):
        try:
            numeric_value = float(value)
        except (OverflowError, TypeError, ValueError) as exc:
            raise UsgsWindowError(
                f"{name} must be finite and within [{lower}, {upper}]"
            ) from exc
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(numeric_value)
            or not lower <= numeric_value <= upper
        ):
            raise UsgsWindowError(f"{name} must be finite and within [{lower}, {upper}]")

    if isinstance(cell_degrees, bool) or not isinstance(cell_degrees, (int, float)):
        raise UsgsWindowError("geo cell size must be finite and in (0, 180]")
    try:
        numeric_cell_degrees = float(cell_degrees)
    except (OverflowError, TypeError, ValueError) as exc:
        raise UsgsWindowError(
            "geo cell size must be finite and in (0, 180]"
        ) from exc
    if (
        isinstance(cell_degrees, bool)
        or not math.isfinite(numeric_cell_degrees)
        or not 0 < numeric_cell_degrees <= 180
    ):
        raise UsgsWindowError("geo cell size must be finite and in (0, 180]")

    normalized_longitude = -180.0 if longitude == 180 else float(longitude)
    latitude_index = math.floor(float(latitude) / numeric_cell_degrees)
    longitude_index = math.floor(normalized_longitude / numeric_cell_degrees)
    return f"lat_{latitude_index}_lon_{longitude_index}"


def _rejected_record(record: str, reason: str, event_id: str | None) -> str:
    raw_bytes = record.encode("utf-8", errors="replace")
    details: dict[str, object] = {
        "reason": reason,
        "source": "usgs",
        "raw_sha256": hashlib.sha256(raw_bytes).hexdigest(),
        "raw_preview": record[:_REJECTED_PREVIEW_LENGTH],
    }
    if event_id:
        details["event_id"] = event_id
    return json.dumps(details, ensure_ascii=True, allow_nan=False)


def classify_valid_record(
    record: str,
    cell_degrees: float = DEFAULT_GEO_CELL_DEGREES,
) -> tuple[str, str]:
    """Route a valid event; only valid USGS events enter the window stream."""
    event_id: str | None = None
    try:
        wrapper = json.loads(record)
        if not isinstance(wrapper, dict):
            raise UsgsWindowError("normalized event record must be an object")
        event = wrapper.get("event")
        if not isinstance(event, dict):
            raise UsgsWindowError("normalized event envelope is missing")
        if event.get("source") != "usgs":
            return OTHER_SOURCE_ROUTE, record

        event_id = event.get("event_id")
        if not isinstance(event_id, str) or not event_id.strip():
            raise UsgsWindowError("USGS event_id is required")

        payload = event.get("payload")
        if not isinstance(payload, dict):
            raise UsgsWindowError("USGS payload must be an object")
        zone_id = usgs_zone_id(
            payload.get("latitude"),
            payload.get("longitude"),
            cell_degrees,
        )

        event_time = wrapper.get("event_time")
        if not isinstance(event_time, dict):
            raise UsgsWindowError("normalized event_time metadata is missing")
        timestamp_ms = event_time.get("epoch_millis")
        if isinstance(timestamp_ms, bool) or not isinstance(timestamp_ms, int):
            raise UsgsWindowError("event_time epoch_millis must be an integer")

        encoded = json.dumps(
            [zone_id, timestamp_ms, event_id, record],
            ensure_ascii=True,
            allow_nan=False,
            separators=(",", ":"),
        )
        return USGS_ROUTE, encoded
    except (json.JSONDecodeError, TypeError, UsgsWindowError) as exc:
        return REJECTED_ROUTE, _rejected_record(record, str(exc), event_id)


def observation_tuple(encoded: str) -> tuple[str, int, str, str, int]:
    """Decode a routed USGS record into the PyFlink tuple type."""
    try:
        values = json.loads(encoded)
    except (json.JSONDecodeError, TypeError) as exc:
        raise UsgsWindowError("routed USGS observation is invalid JSON") from exc
    if (
        not isinstance(values, list)
        or len(values) != 4
        or not isinstance(values[0], str)
        or isinstance(values[1], bool)
        or not isinstance(values[1], int)
        or not isinstance(values[2], str)
        or not isinstance(values[3], str)
    ):
        raise UsgsWindowError("routed USGS observation has an invalid shape")
    return values[0], values[1], values[2], values[3], 1


def _epoch_millis_to_iso(timestamp_ms: int) -> str:
    seconds, milliseconds = divmod(timestamp_ms, 1_000)
    try:
        timestamp = datetime.fromtimestamp(seconds, tz=timezone.utc)
    except (OverflowError, OSError, ValueError) as exc:
        raise UsgsWindowError("window timestamp is outside the supported range") from exc
    return (
        timestamp.replace(microsecond=milliseconds * 1_000)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def format_window_count(
    zone_id: str,
    window_start_ms: int,
    window_end_ms: int,
    event_count: int,
) -> str:
    """Serialize one completed USGS geographic-cell window."""
    if not isinstance(zone_id, str) or not zone_id:
        raise ValueError("zone_id must be a non-empty string")
    if (
        isinstance(event_count, bool)
        or not isinstance(event_count, int)
        or event_count <= 0
    ):
        raise ValueError("event_count must be a positive integer")
    return json.dumps(
        {
            "source": "usgs",
            "event_type": "earthquake_count_by_zone",
            "zone_id": zone_id,
            "window_start_utc": _epoch_millis_to_iso(window_start_ms),
            "window_end_utc_exclusive": _epoch_millis_to_iso(window_end_ms),
            "event_count": event_count,
        },
        ensure_ascii=True,
        allow_nan=False,
        separators=(",", ":"),
    )


def format_late_observation(
    observation: tuple[str, int, str, str, int],
) -> str:
    """Serialize a late USGS event for the job's log output."""
    zone_id, event_time_ms, event_id, record, _count = observation
    wrapper = json.loads(record)
    return json.dumps(
        {
            "reason": "event arrived after its USGS event-time window closed",
            "source": "usgs",
            "event_id": event_id,
            "zone_id": zone_id,
            "event_time_ms": event_time_ms,
            "event_time": wrapper["event_time"]["original"],
            "event_time_utc": wrapper["event_time"]["utc"],
            "event": wrapper["event"],
        },
        ensure_ascii=True,
        allow_nan=False,
        separators=(",", ":"),
    )
