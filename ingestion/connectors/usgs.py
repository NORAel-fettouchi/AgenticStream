"""Fetch and normalize earthquake events from the USGS GeoJSON feed."""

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
from datetime import datetime, timezone
from typing import Any, Sequence

from ingestion.http import HttpClient, HttpClientError
from ingestion.schemas.event import EventValidationError, validate_event

DEFAULT_FEED_URL = (
    "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_hour.geojson"
)
DEFAULT_POLL_INTERVAL_SECONDS = 60.0
FEED_WINDOW_SECONDS = 60 * 60
SEEN_VERSION_RETENTION_SECONDS = 2 * FEED_WINDOW_SECONDS

log = logging.getLogger("usgs_connector")


class UsgsConnectorError(ValueError):
    """The USGS response does not match the expected GeoJSON feed structure."""


class UsgsFeatureError(ValueError):
    """A USGS feature cannot be normalized into a valid AgenticStream event."""


def _epoch_millis_to_iso(value: Any, field_name: str) -> str:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise UsgsFeatureError(f"{field_name} must be finite epoch milliseconds")

    try:
        numeric_value = float(value)
        if not math.isfinite(numeric_value):
            raise UsgsFeatureError(
                f"{field_name} must be finite epoch milliseconds"
            )
        timestamp = datetime.fromtimestamp(numeric_value / 1000, tz=timezone.utc)
    except (OverflowError, OSError, ValueError) as exc:
        raise UsgsFeatureError(f"{field_name} is outside the supported date range") from exc
    return timestamp.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _finite_number(value: Any, field_name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise UsgsFeatureError(f"{field_name} must be numeric")
    try:
        number = float(value)
    except (OverflowError, ValueError) as exc:
        raise UsgsFeatureError(f"{field_name} must be finite") from exc
    if not math.isfinite(number):
        raise UsgsFeatureError(f"{field_name} must be finite")
    return number


def _optional_number(
    properties: dict[str, Any],
    field_name: str,
) -> float | None:
    value = properties.get(field_name)
    if value is None:
        return None
    try:
        return _finite_number(value, field_name)
    except UsgsFeatureError:
        log.warning("Omitting invalid optional USGS field=%s", field_name)
        return None


def _optional_text(
    properties: dict[str, Any],
    field_name: str,
    payload_name: str,
    payload: dict[str, Any],
) -> None:
    value = properties.get(field_name)
    if value is None:
        return
    if isinstance(value, str) and value.strip():
        payload[payload_name] = value.strip()
    else:
        log.warning("Omitting invalid optional USGS field=%s", field_name)


def normalize_feature(
    feature: Any,
    retrieved_at: datetime | None = None,
) -> dict[str, Any]:
    """Normalize one USGS GeoJSON feature into the existing event schema.

    Missing optional values are omitted. Invalid identity, origin time, or
    longitude/latitude make the feature unusable and raise UsgsFeatureError.
    """
    if not isinstance(feature, dict):
        raise UsgsFeatureError("feature must be a JSON object")

    native_id = feature.get("id")
    if not isinstance(native_id, str) or not native_id.strip():
        raise UsgsFeatureError("feature id is required")
    native_id = native_id.strip()

    properties = feature.get("properties")
    if not isinstance(properties, dict):
        raise UsgsFeatureError("feature properties must be a JSON object")

    event_time = _epoch_millis_to_iso(properties.get("time"), "properties.time")

    geometry = feature.get("geometry")
    if not isinstance(geometry, dict) or geometry.get("type") != "Point":
        raise UsgsFeatureError("feature geometry must be a GeoJSON Point")
    coordinates = geometry.get("coordinates")
    if not isinstance(coordinates, (list, tuple)) or len(coordinates) < 2:
        raise UsgsFeatureError("point coordinates must contain longitude and latitude")

    longitude = _finite_number(coordinates[0], "longitude")
    latitude = _finite_number(coordinates[1], "latitude")
    if not -180 <= longitude <= 180:
        raise UsgsFeatureError("longitude must be between -180 and 180")
    if not -90 <= latitude <= 90:
        raise UsgsFeatureError("latitude must be between -90 and 90")

    logical_event_id = f"usgs:{native_id}"
    payload: dict[str, Any] = {
        "logical_event_id": logical_event_id,
        "native_id": native_id,
        "longitude": longitude,
        "latitude": latitude,
    }

    if len(coordinates) > 2 and coordinates[2] is not None:
        try:
            payload["depth_km"] = _finite_number(coordinates[2], "depth_km")
        except UsgsFeatureError:
            log.warning("Omitting invalid optional USGS field=depth_km")

    magnitude = _optional_number(properties, "mag")
    if magnitude is not None:
        payload["magnitude"] = magnitude

    for source_name, payload_name in (
        ("magType", "magnitude_type"),
        ("place", "place"),
        ("url", "source_url"),
    ):
        _optional_text(properties, source_name, payload_name, payload)

    source_updated_at = properties.get("updated")
    if source_updated_at is not None:
        try:
            payload["source_updated_at"] = _epoch_millis_to_iso(
                source_updated_at,
                "properties.updated",
            )
        except UsgsFeatureError:
            log.warning("Omitting invalid optional USGS field=properties.updated")

    version_content = {
        "event_time": event_time,
        "payload": payload,
    }
    canonical_content = json.dumps(
        version_content,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    version_fingerprint = hashlib.sha256(canonical_content).hexdigest()

    retrieved = retrieved_at or datetime.now(timezone.utc)
    if retrieved.tzinfo is None or retrieved.utcoffset() is None:
        raise ValueError("retrieved_at must include a time zone")
    payload["retrieved_at"] = (
        retrieved.astimezone(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )
    payload["version_fingerprint"] = version_fingerprint

    event = {
        "event_id": f"usgs:{native_id}:{version_fingerprint}",
        "source": "usgs",
        "event_type": "earthquake_observed",
        "event_time": event_time,
        "payload": payload,
    }
    try:
        return validate_event(event)
    except EventValidationError as exc:
        raise UsgsFeatureError(f"normalized event failed validation: {exc}") from exc


class UsgsConnector:
    """Poll the USGS all-hour feed without publishing to Kafka."""

    def __init__(
        self,
        feed_url: str | None = None,
        poll_interval_seconds: float | None = None,
        http_client: HttpClient | None = None,
    ) -> None:
        configured_url = feed_url
        if configured_url is None:
            configured_url = os.getenv("USGS_FEED_URL", DEFAULT_FEED_URL)
        if not isinstance(configured_url, str) or not configured_url.strip():
            raise ValueError("USGS feed URL must be a non-empty string")
        self.feed_url = configured_url.strip()

        if poll_interval_seconds is None:
            interval_value = os.getenv("USGS_POLL_INTERVAL_SECONDS")
            if interval_value is None:
                poll_interval_seconds = DEFAULT_POLL_INTERVAL_SECONDS
            else:
                try:
                    poll_interval_seconds = float(interval_value)
                except ValueError as exc:
                    raise ValueError(
                        "USGS_POLL_INTERVAL_SECONDS must be a number"
                    ) from exc
        if (
            isinstance(poll_interval_seconds, bool)
            or not isinstance(poll_interval_seconds, (int, float))
            or not math.isfinite(poll_interval_seconds)
            or poll_interval_seconds <= 0
        ):
            raise ValueError("poll interval must be a finite positive number")
        self.poll_interval_seconds = poll_interval_seconds

        self._owns_http_client = http_client is None
        self.http_client = http_client if http_client is not None else HttpClient()
        self._seen_versions: dict[str, float] = {}

    def close(self) -> None:
        """Close the HTTP client only when this connector created it."""
        if self._owns_http_client:
            self.http_client.close()

    def fetch_once(self) -> list[dict[str, Any]]:
        """Fetch and normalize newly observed event versions from one feed poll."""
        started_at = time.monotonic()
        try:
            feed = self.http_client.get_json(
                self.feed_url,
                headers={"Accept": "application/geo+json"},
            )
        except HttpClientError as exc:
            log.error(
                "USGS feed request failed: error=%s duration_seconds=%.3f",
                type(exc).__name__,
                time.monotonic() - started_at,
            )
            raise
        request_duration = time.monotonic() - started_at

        if not isinstance(feed, dict) or feed.get("type") != "FeatureCollection":
            raise UsgsConnectorError("response must be a GeoJSON FeatureCollection")
        features = feed.get("features")
        if not isinstance(features, list):
            raise UsgsConnectorError("FeatureCollection features must be a list")

        now = time.monotonic()
        self._seen_versions = {
            event_id: first_seen
            for event_id, first_seen in self._seen_versions.items()
            if now - first_seen <= SEEN_VERSION_RETENTION_SECONDS
        }

        normalized: list[dict[str, Any]] = []
        ignored_count = 0
        duplicate_count = 0
        retrieved_at = datetime.now(timezone.utc)

        for index, feature in enumerate(features):
            try:
                event = normalize_feature(feature, retrieved_at=retrieved_at)
            except UsgsFeatureError as exc:
                ignored_count += 1
                log.warning(
                    "Ignoring invalid USGS feature index=%d reason=%s",
                    index,
                    exc,
                )
                continue

            event_id = event["event_id"]
            if event_id in self._seen_versions:
                duplicate_count += 1
                continue
            self._seen_versions[event_id] = now
            normalized.append(event)

        log.info(
            "USGS poll complete: fetched=%d normalized=%d ignored=%d "
            "duplicates=%d request_duration_seconds=%.3f "
            "total_duration_seconds=%.3f",
            len(features),
            len(normalized),
            ignored_count,
            duplicate_count,
            request_duration,
            time.monotonic() - started_at,
        )
        return normalized

    def run_polling(self, stop_event: threading.Event | None = None) -> None:
        """Poll until stopped; wait the configured interval after each poll."""
        stop = stop_event if stop_event is not None else threading.Event()
        log.info(
            "Starting USGS polling: interval_seconds=%.3f",
            self.poll_interval_seconds,
        )
        while not stop.is_set():
            try:
                self.fetch_once()
            except (HttpClientError, UsgsConnectorError) as exc:
                log.error("USGS poll failed: %s", exc)
            if stop.wait(self.poll_interval_seconds):
                break


def main(argv: Sequence[str] | None = None) -> int:
    """Run a single USGS poll or start the periodic poll loop."""
    parser = argparse.ArgumentParser(
        description="Fetch and normalize USGS earthquakes without Kafka"
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="fetch once and print normalized events as JSON lines",
    )
    parser.add_argument("--feed-url", help="override USGS_FEED_URL")
    parser.add_argument(
        "--poll-interval",
        type=float,
        help="override USGS_POLL_INTERVAL_SECONDS",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    connector: UsgsConnector | None = None
    try:
        connector = UsgsConnector(
            feed_url=args.feed_url,
            poll_interval_seconds=args.poll_interval,
        )
        if args.once:
            for event in connector.fetch_once():
                print(json.dumps(event, ensure_ascii=False, allow_nan=False))
        else:
            connector.run_polling()
    except KeyboardInterrupt:
        log.info("USGS polling stopped by user")
    except (HttpClientError, UsgsConnectorError, ValueError) as exc:
        log.error("USGS connector failed: %s", exc)
        return 1
    finally:
        if connector is not None:
            connector.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
