"""Collect USGS, Open-Meteo and GDACS events and publish them to Kafka."""

from __future__ import annotations

import argparse
import logging
import sys
import threading
import time
from contextlib import ExitStack
from typing import Protocol, Sequence

from confluent_kafka import KafkaException, Producer

from ingestion.config import bootstrap_servers
from ingestion.connectors.gdacs import GdacsConnector, GdacsConnectorError
from ingestion.connectors.open_meteo import (
    OpenMeteoConnector,
    OpenMeteoConnectorError,
    OpenMeteoFetchError,
)
from ingestion.connectors.usgs import UsgsConnector, UsgsConnectorError
from ingestion.http import HttpClientError
from ingestion.producers.sample_producer import (
    DeliveryError,
    KafkaEventPublisher,
    TopicNotFoundError,
    producer_config,
)
from ingestion.schemas.event import EventValidationError

log = logging.getLogger("unified_ingestion")


class EventConnector(Protocol):
    """Minimal connector interface used by the unified scheduler."""

    poll_interval_seconds: float

    def fetch_once(self) -> list[dict]: ...

    def close(self) -> None: ...


SOURCE_ERRORS = (
    HttpClientError,
    UsgsConnectorError,
    OpenMeteoConnectorError,
    OpenMeteoFetchError,
    GdacsConnectorError,
)
PUBLISH_ERRORS = (
    KafkaException,
    DeliveryError,
    EventValidationError,
    BufferError,
)


def initialize_connectors(
    resource_stack: ExitStack,
) -> dict[str, EventConnector]:
    """Create each source independently and register successful resources."""
    factories = (
        ("usgs", UsgsConnector),
        ("open_meteo", OpenMeteoConnector),
        ("gdacs", GdacsConnector),
    )
    connectors: dict[str, EventConnector] = {}
    for source, factory in factories:
        try:
            connector = factory()
        except ValueError as exc:
            log.error(
                "Source disabled because its configuration is invalid: "
                "source=%s error=%s",
                source,
                exc,
            )
            continue
        resource_stack.callback(connector.close)
        connectors[source] = connector
        log.info(
            "Source initialized: source=%s interval_seconds=%.3f",
            source,
            connector.poll_interval_seconds,
        )
    return connectors


def run_once(
    connectors: dict[str, EventConnector],
    publisher: KafkaEventPublisher,
) -> dict[str, dict[str, int]]:
    """Fetch and publish each configured source independently once."""
    cycle_started = time.monotonic()
    results: dict[str, dict[str, int]] = {}

    for source, connector in connectors.items():
        source_started = time.monotonic()
        try:
            events = connector.fetch_once()
        except SOURCE_ERRORS as exc:
            results[source] = {"fetched": 0, "published": 0, "errors": 1}
            log.error(
                "Source ingestion failed: source=%s error=%s "
                "duration_seconds=%.3f",
                source,
                exc,
                time.monotonic() - source_started,
            )
            continue

        published_count = 0
        error_count = 0
        for event in events:
            try:
                message = publisher.publish(event)
            except PUBLISH_ERRORS as exc:
                error_count += 1
                event_id = event.get("event_id", "<missing>")
                log.error(
                    "Event publication failed: source=%s event_id=%s error=%s",
                    source,
                    event_id,
                    exc,
                )
                continue

            published_count += 1
            log.debug(
                "Event delivered: source=%s event_id=%s topic=%s "
                "partition=%d offset=%d",
                source,
                event["event_id"],
                message.topic(),
                message.partition(),
                message.offset(),
            )

        results[source] = {
            "fetched": len(events),
            "published": published_count,
            "errors": error_count,
        }
        log.info(
            "Source cycle complete: source=%s fetched=%d published=%d "
            "errors=%d duration_seconds=%.3f",
            source,
            len(events),
            published_count,
            error_count,
            time.monotonic() - source_started,
        )

    total_fetched = sum(result["fetched"] for result in results.values())
    total_published = sum(result["published"] for result in results.values())
    total_errors = sum(result["errors"] for result in results.values())
    log.info(
        "Unified ingestion cycle complete: sources=%d fetched=%d published=%d "
        "errors=%d duration_seconds=%.3f",
        len(results),
        total_fetched,
        total_published,
        total_errors,
        time.monotonic() - cycle_started,
    )
    return results


def run_polling(
    connectors: dict[str, EventConnector],
    publisher: KafkaEventPublisher,
    stop_event: threading.Event | None = None,
) -> None:
    """Poll each source at its own interval using a lightweight serial loop."""
    if not connectors:
        return

    stop = stop_event if stop_event is not None else threading.Event()
    next_poll = {source: time.monotonic() for source in connectors}
    log.info("Starting unified ingestion polling: sources=%d", len(connectors))

    while not stop.is_set():
        now = time.monotonic()
        due_sources = [
            source for source, due_at in next_poll.items() if now >= due_at
        ]
        if due_sources:
            due_connectors = {
                source: connectors[source]
                for source in due_sources
            }
            run_once(due_connectors, publisher)
            completed_at = time.monotonic()
            for source in due_sources:
                next_poll[source] = (
                    completed_at + connectors[source].poll_interval_seconds
                )

        delay = max(0.0, min(next_poll.values()) - time.monotonic())
        if stop.wait(delay):
            break


def main(argv: Sequence[str] | None = None) -> int:
    """Run a one-shot unified ingestion cycle or continuous polling."""
    parser = argparse.ArgumentParser(
        description="Ingest USGS, Open-Meteo and GDACS events into Kafka data.raw"
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="fetch each configured source once and exit",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    try:
        with ExitStack() as resource_stack:
            connectors = initialize_connectors(resource_stack)
            if not connectors:
                log.error("No ingestion source could be initialized")
                return 1

            publisher = KafkaEventPublisher(
                Producer(
                    producer_config(
                        bootstrap_servers(),
                        client_id="agenticstream-unified-ingestion",
                    )
                )
            )
            resource_stack.callback(publisher.close)
            publisher.verify_topic()

            if args.once:
                run_once(connectors, publisher)
            else:
                run_polling(connectors, publisher)
    except KeyboardInterrupt:
        log.info("Unified ingestion stopped by user")
    except (
        KafkaException,
        TopicNotFoundError,
        DeliveryError,
        BufferError,
        ValueError,
    ) as exc:
        log.error("Unified ingestion failed: %s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
