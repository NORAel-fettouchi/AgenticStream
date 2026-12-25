"""Fetch and normalize GDACS disaster notifications from its RSS feed."""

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
import xml.etree.ElementTree as ElementTree
from collections import OrderedDict
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Iterator, Sequence

from ingestion.http import HttpClient, HttpClientError
from ingestion.schemas.event import EventValidationError, validate_event

DEFAULT_FEED_URL = "https://www.gdacs.org/xml/rss.xml"
POLL_INTERVAL_ENV_VAR = "GDACS_POLL_INTERVAL_SECONDS"
DEFAULT_POLL_INTERVAL_SECONDS = 600.0
SEEN_VERSION_RETENTION_SECONDS = 8 * 24 * 60 * 60
MAX_SEEN_VERSIONS = 50_000

GDACS_NAMESPACE = "http://www.gdacs.org"
WGS84_NAMESPACE = "http://www.w3.org/2003/01/geo/wgs84_pos#"
GEORSS_NAMESPACE = "http://www.georss.org/georss"
DC_NAMESPACE = "http://purl.org/dc/elements/1.1/"

log = logging.getLogger("gdacs_connector")


class GdacsConnectorError(ValueError):
    """The GDACS response is not a valid RSS 2.0 feed."""


class GdacsItemError(ValueError):
    """A GDACS item cannot be normalized into a valid AgenticStream event."""


def _tag(local_name: str, namespace: str | None = None) -> str:
    if namespace is None:
        return local_name
    return f"{{{namespace}}}{local_name}"


def _find(
    parent: ElementTree.Element,
    local_name: str,
    namespace: str | None = None,
) -> ElementTree.Element | None:
    return parent.find(_tag(local_name, namespace))


def _text(
    parent: ElementTree.Element,
    local_name: str,
    namespace: str | None = None,
) -> str | None:
    element = _find(parent, local_name, namespace)
    if element is None or element.text is None:
        return None
    value = element.text.strip()
    return value or None


def _parse_timestamp(value: str, field_name: str) -> str:
    """Parse an RFC-style GDACS timestamp and return explicit UTC ISO 8601."""
    try:
        parsed = parsedate_to_datetime(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise GdacsItemError(f"{field_name} is not a valid RFC date") from exc

    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise GdacsItemError(f"{field_name} must include a timezone")

    try:
        return (
            parsed.astimezone(timezone.utc)
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z")
        )
    except (OverflowError, ValueError) as exc:
        raise GdacsItemError(f"{field_name} is outside the supported date range") from exc


def _optional_timestamp(
    item: ElementTree.Element,
    local_name: str,
    *,
    namespace: str | None = GDACS_NAMESPACE,
) -> str | None:
    raw_value = _text(item, local_name, namespace)
    if raw_value is None:
        return None
    try:
        return _parse_timestamp(raw_value, local_name)
    except GdacsItemError as exc:
        log.warning("Ignoring invalid GDACS date field=%s reason=%s", local_name, exc)
        return None


def _optional_measurement(
    item: ElementTree.Element,
    local_name: str,
) -> dict[str, str] | None:
    element = _find(item, local_name, GDACS_NAMESPACE)
    if element is None:
        return None

    measurement: dict[str, str] = {}
    text = (element.text or "").strip()
    if text:
        measurement["text"] = text
    for attribute in ("value", "unit"):
        if attribute in element.attrib:
            measurement[attribute] = element.attrib[attribute].strip()
    return measurement or None


def _optional_boolean(
    item: ElementTree.Element,
    local_name: str,
    payload_name: str,
    payload: dict[str, Any],
) -> None:
    value = _text(item, local_name, GDACS_NAMESPACE)
    if value is None:
        return
    normalized = value.casefold()
    if normalized == "true":
        payload[payload_name] = True
    elif normalized == "false":
        payload[payload_name] = False
    else:
        payload[f"{payload_name}_raw"] = value
        log.warning(
            "Unrecognized GDACS boolean field=%s; preserving raw value",
            local_name,
        )


def _coordinate(
    value: str | None,
    field_name: str,
    minimum: float,
    maximum: float,
) -> float | None:
    if value is None:
        return None
    try:
        number = float(value)
    except (OverflowError, ValueError):
        log.warning("Ignoring invalid GDACS coordinate field=%s", field_name)
        return None
    if not math.isfinite(number) or not minimum <= number <= maximum:
        log.warning("Ignoring out-of-range GDACS coordinate field=%s", field_name)
        return None
    return number


def _parse_geo_point(
    item: ElementTree.Element,
) -> tuple[float, float] | None:
    point = _find(item, "Point", WGS84_NAMESPACE)
    if point is None:
        return None
    latitude = _text(point, "lat", WGS84_NAMESPACE)
    longitude = _text(point, "long", WGS84_NAMESPACE)
    if latitude is None or longitude is None:
        return None

    parsed_latitude = _coordinate(latitude, "geo:lat", -90, 90)
    parsed_longitude = _coordinate(longitude, "geo:long", -180, 180)
    if parsed_latitude is None or parsed_longitude is None:
        return None
    return parsed_latitude, parsed_longitude


def _parse_georss_point(item: ElementTree.Element) -> tuple[float, float] | None:
    raw_point = _text(item, "point", GEORSS_NAMESPACE)
    if raw_point is None:
        return None
    coordinates = raw_point.split()
    if len(coordinates) != 2:
        log.warning("Ignoring invalid GDACS georss:point")
        return None

    latitude = _coordinate(coordinates[0], "georss:point latitude", -90, 90)
    longitude = _coordinate(coordinates[1], "georss:point longitude", -180, 180)
    if latitude is None or longitude is None:
        return None
    return latitude, longitude


def _add_source_point_values(
    item: ElementTree.Element,
    payload: dict[str, Any],
) -> None:
    geo_point: dict[str, str] = {}
    point = _find(item, "Point", WGS84_NAMESPACE)
    if point is not None:
        for local_name, payload_name in (("lat", "latitude"), ("long", "longitude")):
            element = _find(point, local_name, WGS84_NAMESPACE)
            if element is not None:
                geo_point[payload_name] = (element.text or "").strip()
    if geo_point:
        payload["source_geo_point"] = geo_point

    georss_element = _find(item, "point", GEORSS_NAMESPACE)
    if georss_element is not None:
        payload["source_georss_point"] = (georss_element.text or "").strip()


def _normalize_geometry(
    item: ElementTree.Element,
    payload: dict[str, Any],
    event_id: str,
) -> None:
    _add_source_point_values(item, payload)
    geo_point = _parse_geo_point(item)
    georss_point = _parse_georss_point(item)

    if geo_point is not None and georss_point is not None:
        if geo_point != georss_point:
            log.warning(
                "GDACS point representations disagree; omitting match coordinates "
                "event_id=%s",
                event_id,
            )
        else:
            payload["latitude"], payload["longitude"] = geo_point
    elif geo_point is not None:
        payload["latitude"], payload["longitude"] = geo_point
    elif georss_point is not None:
        payload["latitude"], payload["longitude"] = georss_point

    raw_bbox = _text(item, "bbox", GDACS_NAMESPACE)
    if raw_bbox is None:
        return

    payload["source_bbox"] = raw_bbox
    parts = raw_bbox.split()
    if len(parts) != 4:
        log.warning("Ignoring invalid GDACS bbox event_id=%s", event_id)
        return

    bounds: list[float] = []
    for index, raw_value in enumerate(parts):
        is_longitude = index < 2
        bound = _coordinate(
            raw_value,
            f"bbox value {index + 1}",
            -180 if is_longitude else -90,
            180 if is_longitude else 90,
        )
        if bound is None:
            return
        bounds.append(bound)
    # GDACS documents this sequence as lonmin, lonmax, latmin, latmax.
    payload["bbox"] = bounds


def _optional_resource_list(item: ElementTree.Element) -> list[dict[str, Any]]:
    resources_element = _find(item, "resources", GDACS_NAMESPACE)
    if resources_element is None:
        return []

    resources: list[dict[str, Any]] = []
    for resource in resources_element.findall(_tag("resource", GDACS_NAMESPACE)):
        entry: dict[str, Any] = {}
        if resource.attrib:
            entry["attributes"] = dict(resource.attrib)
        for local_name in ("title", "description", "acknowledgements", "accesslevel"):
            value = _text(resource, local_name, GDACS_NAMESPACE)
            if value is not None:
                entry[local_name] = value
        if entry:
            resources.append(entry)
    return resources


def normalize_item(
    item: ElementTree.Element,
    retrieved_at: datetime | None = None,
) -> dict[str, Any]:
    """Normalize one RSS item into the existing AgenticStream event schema."""
    if not isinstance(item, ElementTree.Element) or item.tag != "item":
        raise GdacsItemError("item must be an unqualified RSS item element")

    hazard_type = _text(item, "eventtype", GDACS_NAMESPACE)
    gdacs_event_id = _text(item, "eventid", GDACS_NAMESPACE)
    episode_id = _text(item, "episodeid", GDACS_NAMESPACE)
    if hazard_type is None:
        raise GdacsItemError("gdacs:eventtype is required")
    if gdacs_event_id is None:
        raise GdacsItemError("gdacs:eventid is required")
    if episode_id is None:
        raise GdacsItemError("gdacs:episodeid is required")

    source_updated_at = _optional_timestamp(item, "datemodified")
    published_at = _optional_timestamp(
        item,
        "pubDate",
        namespace=None,
    )
    event_time = source_updated_at or published_at
    if event_time is None:
        raise GdacsItemError(
            "a valid gdacs:datemodified or item pubDate is required"
        )

    logical_event_id = f"gdacs:{hazard_type}:{gdacs_event_id}:{episode_id}"
    payload: dict[str, Any] = {
        "logical_event_id": logical_event_id,
        "hazard_type_code": hazard_type,
        "gdacs_event_id": gdacs_event_id,
        "gdacs_episode_id": episode_id,
    }

    for local_name, payload_name, namespace in (
        ("title", "title", None),
        ("description", "description", None),
        ("link", "source_url", None),
        ("guid", "source_guid", None),
        ("eventname", "event_name", GDACS_NAMESPACE),
        ("alertlevel", "alert_level", GDACS_NAMESPACE),
        ("alertscore", "alert_score", GDACS_NAMESPACE),
        ("episodealertlevel", "episode_alert_level", GDACS_NAMESPACE),
        ("episodealertscore", "episode_alert_score", GDACS_NAMESPACE),
        ("country", "country_text", GDACS_NAMESPACE),
        ("iso3", "iso3", GDACS_NAMESPACE),
        ("cap", "cap_url", GDACS_NAMESPACE),
        ("icon", "icon_url", GDACS_NAMESPACE),
        ("glide", "glide_id", GDACS_NAMESPACE),
        ("version", "gdacs_version", GDACS_NAMESPACE),
        ("subject", "dc_subject", DC_NAMESPACE),
    ):
        value = _text(item, local_name, namespace)
        if value is not None:
            payload[payload_name] = value

    guid_element = _find(item, "guid")
    if guid_element is not None and "isPermaLink" in guid_element.attrib:
        raw_permalink = guid_element.attrib["isPermaLink"].strip()
        if raw_permalink.casefold() in {"true", "false"}:
            payload["guid_is_permalink"] = raw_permalink.casefold() == "true"
        else:
            payload["guid_is_permalink_raw"] = raw_permalink

    for source_name, payload_name in (
        ("datemodified", "source_updated_at"),
        ("dateadded", "source_added_at"),
        ("fromdate", "active_from"),
        ("todate", "active_to"),
    ):
        value = _optional_timestamp(item, source_name)
        if value is not None:
            payload[payload_name] = value
    if published_at is not None:
        payload["published_at"] = published_at

    for source_name, payload_name in (
        ("severity", "severity"),
        ("population", "population_impact"),
        ("vulnerability", "vulnerability"),
    ):
        measurement = _optional_measurement(item, source_name)
        if measurement is not None:
            payload[payload_name] = measurement

    _optional_boolean(item, "iscurrent", "is_current", payload)
    _optional_boolean(item, "temporary", "is_temporary", payload)
    _normalize_geometry(item, payload, gdacs_event_id)

    resources = _optional_resource_list(item)
    if resources:
        payload["source_resources"] = resources

    retrieved = retrieved_at if retrieved_at is not None else datetime.now(timezone.utc)
    if retrieved.tzinfo is None or retrieved.utcoffset() is None:
        raise ValueError("retrieved_at must include a time zone")
    retrieved_iso = (
        retrieved.astimezone(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )

    canonical_content = json.dumps(
        {"event_time": event_time, "payload": payload},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    version_fingerprint = hashlib.sha256(canonical_content).hexdigest()
    payload["retrieved_at"] = retrieved_iso
    payload["version_fingerprint"] = version_fingerprint

    event = {
        "event_id": f"{logical_event_id}:{version_fingerprint}",
        "source": "gdacs",
        "event_type": "disaster_notification",
        "event_time": event_time,
        "payload": payload,
    }
    try:
        return validate_event(event)
    except EventValidationError as exc:
        raise GdacsItemError(f"normalized event failed validation: {exc}") from exc


class GdacsConnector:
    """Poll the GDACS RSS feed and return normalized events without Kafka."""

    def __init__(
        self,
        feed_url: str | None = None,
        poll_interval_seconds: float | None = None,
        http_client: HttpClient | None = None,
    ) -> None:
        configured_url = feed_url
        if configured_url is None:
            configured_url = os.getenv("GDACS_FEED_URL", DEFAULT_FEED_URL)
        if not isinstance(configured_url, str) or not configured_url.strip():
            raise ValueError("GDACS feed URL must be a non-empty string")
        self.feed_url = configured_url.strip()

        if poll_interval_seconds is None:
            interval_value = os.getenv(POLL_INTERVAL_ENV_VAR)
            if interval_value is None:
                poll_interval_seconds = DEFAULT_POLL_INTERVAL_SECONDS
            else:
                try:
                    poll_interval_seconds = float(interval_value)
                except ValueError as exc:
                    raise ValueError(
                        f"{POLL_INTERVAL_ENV_VAR} must be a number"
                    ) from exc
        if (
            isinstance(poll_interval_seconds, bool)
            or not isinstance(poll_interval_seconds, (int, float))
            or not math.isfinite(poll_interval_seconds)
            or poll_interval_seconds <= 0
        ):
            raise ValueError("poll interval must be a finite positive number")
        self.poll_interval_seconds = float(poll_interval_seconds)

        self._owns_http_client = http_client is None
        self.http_client = http_client if http_client is not None else HttpClient()
        self._seen_versions: OrderedDict[str, float] = OrderedDict()

    def close(self) -> None:
        """Close the HTTP client only when this connector created it."""
        if self._owns_http_client:
            self.http_client.close()

    def fetch_once(self) -> list[dict[str, Any]]:
        """Fetch one RSS document and return only new, valid event versions."""
        started_at = time.monotonic()
        try:
            root = self.http_client.get_xml(
                self.feed_url,
                headers={"Accept": "application/rss+xml, application/xml"},
            )
        except HttpClientError as exc:
            log.error(
                "GDACS feed request failed: error=%s duration_seconds=%.3f",
                type(exc).__name__,
                time.monotonic() - started_at,
            )
            raise
        request_duration = time.monotonic() - started_at

        if (
            not isinstance(root, ElementTree.Element)
            or root.tag != "rss"
            or root.get("version") != "2.0"
            or root.find("channel") is None
        ):
            raise GdacsConnectorError(
                "response must be an RSS 2.0 document with a channel element"
            )
        items = root.findall("./channel/item")

        now = time.monotonic()
        self._seen_versions = OrderedDict(
            (event_id, first_seen)
            for event_id, first_seen in self._seen_versions.items()
            if now - first_seen <= SEEN_VERSION_RETENTION_SECONDS
        )

        retrieved_at = datetime.now(timezone.utc)
        normalized: list[dict[str, Any]] = []
        ignored_count = 0
        duplicate_count = 0
        for index, item in enumerate(items):
            try:
                event = normalize_item(item, retrieved_at=retrieved_at)
            except GdacsItemError as exc:
                ignored_count += 1
                log.warning(
                    "Ignoring invalid GDACS item index=%d reason=%s",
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

        while len(self._seen_versions) > MAX_SEEN_VERSIONS:
            self._seen_versions.popitem(last=False)

        log.info(
            "GDACS poll complete: fetched=%d normalized=%d ignored=%d "
            "duplicates=%d request_duration_seconds=%.3f "
            "total_duration_seconds=%.3f",
            len(items),
            len(normalized),
            ignored_count,
            duplicate_count,
            request_duration,
            time.monotonic() - started_at,
        )
        return normalized

    def run_polling(
        self,
        stop_event: threading.Event | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Yield new events at the configured interval until stopped."""
        stop = stop_event if stop_event is not None else threading.Event()
        log.info(
            "Starting GDACS polling: interval_seconds=%.3f",
            self.poll_interval_seconds,
        )
        while not stop.is_set():
            try:
                events = self.fetch_once()
            except (HttpClientError, GdacsConnectorError) as exc:
                log.error("GDACS poll failed: %s", exc)
            else:
                yield from events

            if stop.wait(self.poll_interval_seconds):
                break


def main(argv: Sequence[str] | None = None) -> int:
    """Run one GDACS fetch or print normalized events while polling."""
    parser = argparse.ArgumentParser(
        description="Fetch and normalize GDACS notifications without Kafka"
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="fetch once and print normalized events as JSON Lines",
    )
    parser.add_argument("--feed-url", help="override GDACS_FEED_URL")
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

    connector: GdacsConnector | None = None
    try:
        connector = GdacsConnector(
            feed_url=args.feed_url,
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
        log.info("GDACS polling stopped by user")
    except (HttpClientError, GdacsConnectorError, ValueError) as exc:
        log.error("GDACS connector failed: %s", exc)
        return 1
    finally:
        if connector is not None:
            connector.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
