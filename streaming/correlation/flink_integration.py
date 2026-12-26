"""Pure-Python helpers for the Flink correlation integration (Phase 3.8).

These functions have no dependency on PyFlink, Kafka, or Docker, so they can
be unit tested locally. The Flink job in ``streaming/jobs/kafka_correlation.py``
imports and reuses them.
"""

from __future__ import annotations

import json
import os
from typing import Any


GLOBAL_KEY = "agenticstream-correlation"


class CorrelationJobSettings:
    """Configuration for the Flink correlation job, read from environment."""

    def __init__(
        self,
        kafka_bootstrap_servers: str = "kafka:19092",
        kafka_topic: str = "data.raw",
        kafka_group_id: str = "agenticstream-flink-correlation",
        kafka_starting_offsets: str = "earliest",
        kafka_bounded: bool = False,
        output_topic: str = "data.features",
        state_ttl_hours: int = 24,
    ) -> None:
        self.kafka_bootstrap_servers = kafka_bootstrap_servers
        self.kafka_topic = kafka_topic
        self.kafka_group_id = kafka_group_id
        self.kafka_starting_offsets = kafka_starting_offsets
        self.kafka_bounded = kafka_bounded
        self.output_topic = output_topic
        self.state_ttl_hours = state_ttl_hours

    @classmethod
    def from_environ(
        cls, environ: dict[str, str] | None = None
    ) -> "CorrelationJobSettings":
        """Read configuration from an environment-like mapping."""

        values = os.environ if environ is None else environ

        def read_bool(name: str, default: bool) -> bool:
            raw = values.get(name)
            if raw is None:
                return default
            normalized = raw.strip().lower()
            if normalized in {"1", "true", "yes"}:
                return True
            if normalized in {"0", "false", "no"}:
                return False
            raise ValueError(
                f"{name} must be one of true/false, yes/no, or 1/0"
            )

        return cls(
            kafka_bootstrap_servers=values.get(
                "CORRELATION_KAFKA_BOOTSTRAP_SERVERS", "kafka:19092"
            ),
            kafka_topic=values.get("CORRELATION_KAFKA_TOPIC", "data.raw"),
            kafka_group_id=values.get(
                "CORRELATION_KAFKA_GROUP_ID",
                "agenticstream-flink-correlation",
            ),
            kafka_starting_offsets=values.get(
                "CORRELATION_KAFKA_STARTING_OFFSETS", "earliest"
            ),
            kafka_bounded=read_bool("CORRELATION_KAFKA_BOUNDED", False),
            output_topic=values.get("CORRELATION_OUTPUT_TOPIC", "data.features"),
            state_ttl_hours=int(
                values.get("CORRELATION_STATE_TTL_HOURS", "24")
            ),
        )


# ---------------------------------------------------------------------------
# Event classification helpers
# ---------------------------------------------------------------------------


def parse_event_wrapper(record: str) -> dict[str, Any] | None:
    """Parse a parsed-event JSON record. Returns None on malformed input."""
    try:
        wrapper = json.loads(record)
    except (json.JSONDecodeError, TypeError):
        return None
    if not isinstance(wrapper, dict):
        return None
    return wrapper


def event_from_wrapper(wrapper: dict[str, Any]) -> dict[str, Any] | None:
    """Extract the inner event object from a parsed-event wrapper."""
    event = wrapper.get("event")
    if not isinstance(event, dict):
        return None
    return event


def is_usgs_earthquake(record: str) -> bool:
    """Return True when the record is a valid USGS earthquake_observed event."""
    wrapper = parse_event_wrapper(record)
    if wrapper is None:
        return False
    event = event_from_wrapper(wrapper)
    if event is None:
        return False
    return (
        event.get("source") == "usgs"
        and event.get("event_type") == "earthquake_observed"
    )


def is_gdacs_notification(record: str) -> bool:
    """Return True when the record is a valid GDACS disaster_notification."""
    wrapper = parse_event_wrapper(record)
    if wrapper is None:
        return False
    event = event_from_wrapper(wrapper)
    if event is None:
        return False
    return (
        event.get("source") == "gdacs"
        and event.get("event_type") == "disaster_notification"
    )


def serialize_correlation(result: Any) -> str:
    """Serialize a CorrelationResult to a compact JSON string."""
    return json.dumps(
        result.to_dict(),
        ensure_ascii=True,
        allow_nan=False,
        separators=(",", ":"),
    )


# ---------------------------------------------------------------------------
# Mock event builders (for tests)
# ---------------------------------------------------------------------------


def make_usgs_wrapper(
    event_id: str = "usgs:us7000example:version",
    event_time: str = "2026-12-25T12:00:00Z",
    latitude: float = 40.7,
    longitude: float = -73.9,
    magnitude: float = 4.2,
) -> str:
    """Build a parsed-event wrapper JSON string for a USGS earthquake."""
    event = {
        "event_id": event_id,
        "source": "usgs",
        "event_type": "earthquake_observed",
        "event_time": event_time,
        "payload": {
            "logical_event_id": f"usgs:{event_id.split(':')[1]}",
            "native_id": "us7000example",
            "latitude": latitude,
            "longitude": longitude,
            "magnitude": magnitude,
        },
    }
    return json.dumps(
        {
            "event": event,
            "event_time": {
                "original": event_time,
                "utc": event_time,
                "epoch_millis": 1_798_200_000_000,
            },
        }
    )


def make_gdacs_wrapper(
    event_id: str = "gdacs:EQ:123:4:version",
    event_time: str = "2026-12-25T12:00:00Z",
    hazard_type_code: str = "EQ",
    latitude: float = 40.7,
    longitude: float = -73.9,
    active_from: str = "2026-12-25T11:00:00Z",
    active_to: str = "2026-12-25T13:00:00Z",
    alert_level: str = "Orange",
) -> str:
    """Build a parsed-event wrapper JSON string for a GDACS notification."""
    event = {
        "event_id": event_id,
        "source": "gdacs",
        "event_type": "disaster_notification",
        "event_time": event_time,
        "payload": {
            "logical_event_id": f"gdacs:{hazard_type_code}:123:4",
            "hazard_type_code": hazard_type_code,
            "gdacs_event_id": "123",
            "gdacs_episode_id": "4",
            "latitude": latitude,
            "longitude": longitude,
            "active_from": active_from,
            "active_to": active_to,
            "alert_level": alert_level,
        },
    }
    return json.dumps(
        {
            "event": event,
            "event_time": {
                "original": event_time,
                "utc": event_time,
                "epoch_millis": 1_798_200_000_000,
            },
        }
    )
