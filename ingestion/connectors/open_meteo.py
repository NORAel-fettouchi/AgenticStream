"""Fetch and normalize Open-Meteo hourly forecast events."""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import math
import os
import sys
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Iterator, Sequence

from ingestion.http import HttpClient, HttpClientError
from ingestion.schemas.event import EventValidationError, validate_event

API_ENDPOINT = "https://api.open-meteo.com/v1/forecast"
LOCATIONS_ENV_VAR = "OPEN_METEO_LOCATIONS"
POLL_INTERVAL_ENV_VAR = "OPEN_METEO_POLL_INTERVAL_SECONDS"
DEFAULT_POLL_INTERVAL_SECONDS = 900.0
DEFAULT_FORECAST_DAYS = 7
SEEN_VERSION_RETENTION_SECONDS = 8 * 24 * 60 * 60
MAX_SEEN_VERSIONS = 50_000

HOURLY_VARIABLES = (
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "weather_code",
)

log = logging.getLogger("open_meteo_connector")


class OpenMeteoConnectorError(ValueError):
    """Invalid Open-Meteo configuration or response data."""


class OpenMeteoFetchError(RuntimeError):
    """One or more configured locations could not be fetched."""

    def __init__(self, failures: Sequence[tuple[str, Exception]]) -> None:
        self.failures = tuple(failures)
        summary = ", ".join(
            f"{location_id} ({error})"
            for location_id, error in failures
        )
        super().__init__(f"Open-Meteo fetch failed for location(s): {summary}")


@dataclass(frozen=True)
class OpenMeteoLocation:
    """A configured forecast location with a stable project identifier."""

    location_id: str
    latitude: float
    longitude: float
    name: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.location_id, str) or not self.location_id.strip():
            raise OpenMeteoConnectorError("location_id must be a non-empty string")
        object.__setattr__(self, "location_id", self.location_id.strip())

        if self.name is not None:
            if not isinstance(self.name, str):
                raise OpenMeteoConnectorError("location name must be a string")
            object.__setattr__(self, "name", self.name.strip() or None)

        for field_name, value, minimum, maximum in (
            ("latitude", self.latitude, -90.0, 90.0),
            ("longitude", self.longitude, -180.0, 180.0),
        ):
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise OpenMeteoConnectorError(
                    f"{field_name} must be finite and between {minimum:g} and {maximum:g}"
                )
            try:
                coordinate = float(value)
            except (OverflowError, ValueError) as exc:
                raise OpenMeteoConnectorError(
                    f"{field_name} must be finite and between {minimum:g} and {maximum:g}"
                ) from exc
            if not math.isfinite(coordinate) or not minimum <= coordinate <= maximum:
                raise OpenMeteoConnectorError(
                    f"{field_name} must be finite and between {minimum:g} and {maximum:g}"
                )
            object.__setattr__(self, field_name, coordinate)


def parse_locations(raw_locations: str) -> tuple[OpenMeteoLocation, ...]:
    """Parse the required JSON location list from the process environment."""
    try:
        definitions = json.loads(raw_locations)
    except (TypeError, json.JSONDecodeError) as exc:
        raise OpenMeteoConnectorError(
            f"{LOCATIONS_ENV_VAR} must contain a JSON array"
        ) from exc

    if not isinstance(definitions, list) or not definitions:
        raise OpenMeteoConnectorError(
            f"{LOCATIONS_ENV_VAR} must define at least one location"
        )

    locations: list[OpenMeteoLocation] = []
    seen_ids: set[str] = set()
    required_fields = {"location_id", "latitude", "longitude"}
    allowed_fields = required_fields | {"name"}

    for index, definition in enumerate(definitions):
        if not isinstance(definition, dict):
            raise OpenMeteoConnectorError(
                f"location at index {index} must be a JSON object"
            )
        missing = required_fields - definition.keys()
        unknown = definition.keys() - allowed_fields
        if missing:
            raise OpenMeteoConnectorError(
                f"location at index {index} is missing: {', '.join(sorted(missing))}"
            )
        if unknown:
            raise OpenMeteoConnectorError(
                f"location at index {index} has unknown fields: "
                f"{', '.join(sorted(unknown))}"
            )

        location = OpenMeteoLocation(**definition)
        if location.location_id in seen_ids:
            raise OpenMeteoConnectorError(
                f"duplicate location_id: {location.location_id}"
            )
        seen_ids.add(location.location_id)
        locations.append(location)

    return tuple(locations)


def load_locations_from_environment() -> tuple[OpenMeteoLocation, ...]:
    """Load required locations; no fabricated default is provided."""
    raw_locations = os.getenv(LOCATIONS_ENV_VAR)
    if raw_locations is None or not raw_locations.strip():
        raise OpenMeteoConnectorError(
            f"{LOCATIONS_ENV_VAR} is required; configure at least one location"
        )
    return parse_locations(raw_locations)


def _utc_datetime(value: Any, field_name: str) -> datetime:
    if not isinstance(value, str) or "T" not in value:
        raise OpenMeteoConnectorError(f"{field_name} must be an ISO 8601 date-time")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise OpenMeteoConnectorError(
            f"{field_name} must be an ISO 8601 date-time"
        ) from exc

    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _format_utc(value: datetime) -> str:
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _normalize_weather_value(variable: str, value: Any) -> float | int:
    if variable == "weather_code":
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise OpenMeteoConnectorError("weather_code must be a non-negative integer")
        return value

    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise OpenMeteoConnectorError(f"{variable} must be numeric")
    try:
        normalized = float(value)
    except (OverflowError, ValueError) as exc:
        raise OpenMeteoConnectorError(f"{variable} must be finite") from exc
    if not math.isfinite(normalized):
        raise OpenMeteoConnectorError(f"{variable} must be finite")
    if variable == "relative_humidity_2m" and not 0 <= normalized <= 100:
        raise OpenMeteoConnectorError("relative_humidity_2m must be between 0 and 100")
    if variable in {"precipitation", "wind_speed_10m"} and normalized < 0:
        raise OpenMeteoConnectorError(f"{variable} must be non-negative")
    return normalized


def normalize_hourly_response(
    location: OpenMeteoLocation,
    response: Any,
    retrieved_at: datetime | None = None,
) -> list[dict[str, Any]]:
    """Convert one API response into one validated event per usable hour."""
    if not isinstance(response, dict):
        raise OpenMeteoConnectorError("API response must be a JSON object")
    hourly = response.get("hourly")
    hourly_units = response.get("hourly_units")
    if not isinstance(hourly, dict) or not isinstance(hourly_units, dict):
        raise OpenMeteoConnectorError(
            "API response must contain hourly and hourly_units objects"
        )

    times = hourly.get("time")
    if not isinstance(times, list):
        raise OpenMeteoConnectorError("hourly.time must be a list")

    arrays: dict[str, list[Any]] = {}
    units: dict[str, str] = {}
    for variable in HOURLY_VARIABLES:
        values = hourly.get(variable)
        if not isinstance(values, list):
            raise OpenMeteoConnectorError(
                f"hourly.{variable} must be a list"
            )
        if len(values) != len(times):
            raise OpenMeteoConnectorError(
                f"hourly.{variable} length does not match hourly.time"
            )
        unit = hourly_units.get(variable)
        if not isinstance(unit, str) or not unit.strip():
            raise OpenMeteoConnectorError(
                f"hourly_units.{variable} must be a non-empty string"
            )
        arrays[variable] = values
        units[variable] = unit.strip()

    retrieved = retrieved_at if retrieved_at is not None else datetime.now(timezone.utc)
    if retrieved.tzinfo is None or retrieved.utcoffset() is None:
        raise ValueError("retrieved_at must include a time zone")
    retrieved_iso = _format_utc(retrieved.astimezone(timezone.utc))

    events: list[dict[str, Any]] = []
    for hour_index, raw_valid_time in enumerate(times):
        try:
            valid_time = _format_utc(_utc_datetime(raw_valid_time, "hourly.time"))
        except OpenMeteoConnectorError as exc:
            log.warning(
                "Skipping Open-Meteo hour: location_id=%s index=%d reason=%s",
                location.location_id,
                hour_index,
                exc,
            )
            continue

        values_for_hour: dict[str, float | int] = {}
        units_for_hour: dict[str, str] = {}
        for variable in HOURLY_VARIABLES:
            raw_value = arrays[variable][hour_index]
            if raw_value is None:
                continue
            try:
                values_for_hour[variable] = _normalize_weather_value(
                    variable,
                    raw_value,
                )
            except OpenMeteoConnectorError as exc:
                log.warning(
                    "Omitting invalid Open-Meteo value: location_id=%s "
                    "valid_time=%s variable=%s reason=%s",
                    location.location_id,
                    valid_time,
                    variable,
                    exc,
                )
                continue
            units_for_hour[variable] = units[variable]

        if not values_for_hour:
            log.warning(
                "Skipping Open-Meteo hour without usable values: "
                "location_id=%s valid_time=%s",
                location.location_id,
                valid_time,
            )
            continue

        canonical_values = json.dumps(
            {"values": values_for_hour, "units": units_for_hour},
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
        version_fingerprint = hashlib.sha256(canonical_values).hexdigest()
        logical_event_id = (
            f"open_meteo:{location.location_id}:{valid_time}"
        )
        payload: dict[str, Any] = {
            "data_kind": "model_forecast",
            "location_id": location.location_id,
            "latitude": location.latitude,
            "longitude": location.longitude,
            "valid_time": valid_time,
            "retrieved_at": retrieved_iso,
            "logical_event_id": logical_event_id,
            "version_fingerprint": version_fingerprint,
            "values": values_for_hour,
            "units": units_for_hour,
        }
        if location.name is not None:
            payload["location_name"] = location.name

        event = {
            "event_id": (
                f"open_meteo:{location.location_id}:{valid_time}:"
                f"{version_fingerprint}"
            ),
            "source": "open_meteo",
            "event_type": "weather_forecast",
            "event_time": valid_time,
            "payload": payload,
        }
        try:
            events.append(validate_event(event))
        except EventValidationError as exc:
            raise OpenMeteoConnectorError(
                f"normalized event failed validation: {exc}"
            ) from exc

    return events


class OpenMeteoConnector:
    """Fetch forecasts sequentially for configured locations."""

    def __init__(
        self,
        locations: Sequence[OpenMeteoLocation] | None = None,
        poll_interval_seconds: float | None = None,
        http_client: HttpClient | None = None,
    ) -> None:
        configured_locations = (
            load_locations_from_environment() if locations is None else tuple(locations)
        )
        if not configured_locations:
            raise OpenMeteoConnectorError("at least one location is required")
        if any(not isinstance(item, OpenMeteoLocation) for item in configured_locations):
            raise OpenMeteoConnectorError(
                "locations must contain OpenMeteoLocation instances"
            )
        location_ids = [item.location_id for item in configured_locations]
        if len(location_ids) != len(set(location_ids)):
            raise OpenMeteoConnectorError("location_id values must be unique")
        self.locations = tuple(configured_locations)

        if poll_interval_seconds is None:
            interval_value = os.getenv(POLL_INTERVAL_ENV_VAR)
            if interval_value is None:
                poll_interval_seconds = DEFAULT_POLL_INTERVAL_SECONDS
            else:
                try:
                    poll_interval_seconds = float(interval_value)
                except ValueError as exc:
                    raise OpenMeteoConnectorError(
                        f"{POLL_INTERVAL_ENV_VAR} must be a number"
                    ) from exc
        if (
            isinstance(poll_interval_seconds, bool)
            or not isinstance(poll_interval_seconds, (int, float))
            or not math.isfinite(poll_interval_seconds)
            or poll_interval_seconds <= 0
        ):
            raise OpenMeteoConnectorError(
                "poll interval must be a finite positive number"
            )
        self.poll_interval_seconds = float(poll_interval_seconds)

        self._owns_http_client = http_client is None
        self.http_client = http_client if http_client is not None else HttpClient()
        self._seen_versions: OrderedDict[str, float] = OrderedDict()

    def close(self) -> None:
        """Close the HTTP client only when this connector created it."""
        if self._owns_http_client:
            self.http_client.close()

    def fetch_location(
        self,
        location: OpenMeteoLocation,
    ) -> list[dict[str, Any]]:
        """Fetch and normalize one location's hourly forecast."""
        params = {
            "latitude": location.latitude,
            "longitude": location.longitude,
            "hourly": ",".join(HOURLY_VARIABLES),
            "temperature_unit": "celsius",
            "wind_speed_unit": "kmh",
            "precipitation_unit": "mm",
            "timezone": "UTC",
            "forecast_days": DEFAULT_FORECAST_DAYS,
        }
        started_at = time.monotonic()
        try:
            response = self.http_client.get_json(
                API_ENDPOINT,
                params=params,
                headers={"Accept": "application/json"},
            )
        except HttpClientError as exc:
            log.error(
                "Open-Meteo request failed: location_id=%s error=%s "
                "duration_seconds=%.3f",
                location.location_id,
                type(exc).__name__,
                time.monotonic() - started_at,
            )
            raise

        events = normalize_hourly_response(
            location,
            response,
            retrieved_at=datetime.now(timezone.utc),
        )
        log.info(
            "Open-Meteo location fetched: location_id=%s events=%d "
            "duration_seconds=%.3f",
            location.location_id,
            len(events),
            time.monotonic() - started_at,
        )
        return events

    def fetch_once(self) -> list[dict[str, Any]]:
        """Fetch all locations and return newly observed forecast versions.

        If any location fails, raise an explicit aggregate error and leave the
        in-memory deduplication state unchanged.
        """
        fetched_events: list[dict[str, Any]] = []
        failures: list[tuple[str, Exception]] = []
        for location in self.locations:
            try:
                fetched_events.extend(self.fetch_location(location))
            except (HttpClientError, OpenMeteoConnectorError) as exc:
                failures.append((location.location_id, exc))
                log.error(
                    "Open-Meteo location failed: location_id=%s reason=%s",
                    location.location_id,
                    exc,
                )

        if failures:
            raise OpenMeteoFetchError(failures)

        now = time.monotonic()
        self._seen_versions = OrderedDict(
            (event_id, first_seen)
            for event_id, first_seen in self._seen_versions.items()
            if now - first_seen <= SEEN_VERSION_RETENTION_SECONDS
        )
        new_events: list[dict[str, Any]] = []
        duplicate_count = 0
        for event in fetched_events:
            event_id = event["event_id"]
            if event_id in self._seen_versions:
                duplicate_count += 1
                continue
            self._seen_versions[event_id] = now
            new_events.append(event)

        while len(self._seen_versions) > MAX_SEEN_VERSIONS:
            self._seen_versions.popitem(last=False)

        log.info(
            "Open-Meteo poll complete: locations=%d fetched=%d normalized=%d "
            "duplicates=%d",
            len(self.locations),
            len(fetched_events),
            len(new_events),
            duplicate_count,
        )
        return new_events

    def run_polling(
        self,
        stop_event: threading.Event | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Yield new events from each poll until stopped."""
        stop = stop_event if stop_event is not None else threading.Event()
        log.info(
            "Starting Open-Meteo polling: locations=%d interval_seconds=%.3f",
            len(self.locations),
            self.poll_interval_seconds,
        )
        while not stop.is_set():
            try:
                events = self.fetch_once()
            except (HttpClientError, OpenMeteoConnectorError, OpenMeteoFetchError) as exc:
                log.error("Open-Meteo poll failed: %s", exc)
            else:
                yield from events

            if stop.wait(self.poll_interval_seconds):
                break


def main(argv: Sequence[str] | None = None) -> int:
    """Run a one-shot fetch or print JSON Lines while polling continuously."""
    parser = argparse.ArgumentParser(
        description="Fetch Open-Meteo hourly forecasts for configured locations",
        epilog=(
            f"Set {LOCATIONS_ENV_VAR} to a JSON array of objects containing "
            "location_id, latitude, longitude, and optional name."
        ),
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="fetch once and print normalized events as JSON Lines",
    )
    parser.add_argument(
        "--poll-interval",
        type=float,
        help=f"override {POLL_INTERVAL_ENV_VAR}",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    connector: OpenMeteoConnector | None = None
    try:
        connector = OpenMeteoConnector(
            poll_interval_seconds=args.poll_interval,
        )
        events = (
            iter(connector.fetch_once())
            if args.once
            else connector.run_polling()
        )
        for event in events:
            print(json.dumps(event, ensure_ascii=False, allow_nan=False))
    except KeyboardInterrupt:
        log.info("Open-Meteo polling stopped by user")
    except (
        HttpClientError,
        OpenMeteoConnectorError,
        OpenMeteoFetchError,
        ValueError,
    ) as exc:
        log.error("Open-Meteo connector failed: %s", exc)
        return 1
    finally:
        if connector is not None:
            connector.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
