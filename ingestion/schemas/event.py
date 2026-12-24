"""Common JSON event schema (documented in docs/data_dictionary.md)."""
import json
from datetime import datetime
from typing import Any

REQUIRED_FIELDS = ("event_id", "source", "event_type", "event_time", "payload")
OPTIONAL_FIELDS = ("repository",)


class EventValidationError(ValueError):
    """The message is not a valid AgenticStream event."""


def validate_event(event: Any) -> dict:
    """Return the event unchanged, or raise EventValidationError."""
    if not isinstance(event, dict):
        raise EventValidationError("event must be a JSON object")

    missing = [name for name in REQUIRED_FIELDS if name not in event]
    if missing:
        raise EventValidationError(f"missing fields: {', '.join(missing)}")

    unknown = sorted(set(event) - set(REQUIRED_FIELDS) - set(OPTIONAL_FIELDS))
    if unknown:
        raise EventValidationError(f"unknown fields: {', '.join(unknown)}")

    for name in ("event_id", "source", "event_type", "event_time", *OPTIONAL_FIELDS):
        if name in event and (not isinstance(event[name], str) or not event[name].strip()):
            raise EventValidationError(f"{name} must be a non-empty string")

    try:
        event_time = datetime.fromisoformat(event["event_time"])
    except ValueError as exc:
        raise EventValidationError("event_time must be ISO 8601") from exc
    if event_time.tzinfo is None:
        raise EventValidationError("event_time must include a time zone, e.g. 'Z'")

    if not isinstance(event["payload"], dict):
        raise EventValidationError("payload must be a JSON object")
    return event


def serialize_event(event: dict) -> bytes:
    """Validate an event and encode it as UTF-8 JSON."""
    validate_event(event)
    try:
        return json.dumps(event, ensure_ascii=False, allow_nan=False).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise EventValidationError(f"event is not JSON serializable: {exc}") from exc


def _reject_constant(value: str) -> None:
    raise ValueError(f"{value} is not valid JSON")


def deserialize_event(raw: bytes | None) -> dict:
    """Decode and validate a Kafka message value."""
    if raw is None:
        raise EventValidationError("empty message")
    try:
        event = json.loads(raw.decode("utf-8"), parse_constant=_reject_constant)
    except (ValueError, RecursionError) as exc:
        raise EventValidationError(f"invalid UTF-8 JSON: {exc}") from exc
    return validate_event(event)
