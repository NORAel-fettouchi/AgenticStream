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

from ingestion.config import (
    bootstrap_servers,
    outbox_busy_timeout_ms,
    outbox_database_path,
)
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
from ingestion.outbox import (
    DispatcherAlreadyRunningError,
    OutboxDispatcher,
    OutboxError,
    OutboxStore,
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
    outbox: OutboxStore,
    dispatcher: OutboxDispatcher,
) -> dict[str, dict[str, int]]:
    """Fetch each source, durably enqueue its events, then dispatch pending rows."""
    cycle_started = time.monotonic()
    results: dict[str, dict[str, int]] = {}

    for source, connector in connectors.items():
        source_started = time.monotonic()
        try:
            events = connector.fetch_once()
        except SOURCE_ERRORS as exc:
            results[source] = {
                "fetched": 0,
                "queued": 0,
                "published": 0,
                "errors": 1,
            }
            log.error(
                "Source ingestion failed: source=%s error=%s "
                "duration_seconds=%.3f",
                source,
                exc,
                time.monotonic() - source_started,
            )
            continue

        queued_count = 0
        error_count = 0
        for event in events:
            try:
                inserted = outbox.enqueue(event)
            except (OutboxError, EventValidationError) as exc:
                error_count += 1
                event_id = (
                    event.get("event_id", "<missing>")
                    if isinstance(event, dict)
                    else "<invalid>"
                )
                log.error(
                    "Event was not queued: source=%s event_id=%s error=%s",
                    source,
                    event_id,
                    exc,
                )
                continue
            if inserted:
                queued_count += 1

        results[source] = {
            "fetched": len(events),
            "queued": queued_count,
            "published": 0,
            "errors": error_count,
        }
        log.info(
            "Source cycle complete: source=%s fetched=%d queued=%d "
            "errors=%d duration_seconds=%.3f",
            source,
            len(events),
            queued_count,
            error_count,
            time.monotonic() - source_started,
        )

    dispatch_result = dispatcher.dispatch_pending()
    by_source = dispatch_result["by_source"]
    for source, source_result in by_source.items():
        result = results.setdefault(
            source,
            {"fetched": 0, "queued": 0, "published": 0, "errors": 0},
        )
        result["published"] += source_result["published"]
        result["errors"] += source_result["failed"]

    total_fetched = sum(result["fetched"] for result in results.values())
    total_queued = sum(result["queued"] for result in results.values())
    total_published = sum(result["published"] for result in results.values())
    total_errors = sum(result["errors"] for result in results.values())
    log.info(
        "Unified ingestion cycle complete: sources=%d fetched=%d queued=%d "
        "published=%d pending=%d errors=%d duration_seconds=%.3f",
        len(results),
        total_fetched,
        total_queued,
        total_published,
        outbox.status_counts().get("PENDING", 0),
        total_errors,
        time.monotonic() - cycle_started,
    )
    return results


def run_polling(
    connectors: dict[str, EventConnector],
    outbox: OutboxStore,
    dispatcher: OutboxDispatcher,
    stop_event: threading.Event | None = None,
) -> None:
    """Poll sources and retry pending rows with a lightweight serial loop."""
    if not connectors and not outbox.status_counts().get("PENDING", 0):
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
            run_once(due_connectors, outbox, dispatcher)
            completed_at = time.monotonic()
            for source in due_sources:
                next_poll[source] = (
                    completed_at + connectors[source].poll_interval_seconds
                )
        else:
            dispatch_result = dispatcher.dispatch_pending()
            if dispatch_result["attempted"]:
                log.info(
                    "Outbox retry cycle complete: attempted=%d published=%d "
                    "failed=%d pending=%d",
                    dispatch_result["attempted"],
                    dispatch_result["published"],
                    dispatch_result["failed"],
                    outbox.status_counts().get("PENDING", 0),
                )

        next_delays = [
            max(0.0, due_at - time.monotonic())
            for due_at in next_poll.values()
        ]
        retry_delay = dispatcher.seconds_until_next_attempt()
        if retry_delay is not None:
            next_delays.append(retry_delay)
        if not next_delays:
            return
        delay = min(next_delays)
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
                log.warning(
                    "No ingestion source is configured; pending outbox rows "
                    "will still be dispatched"
                )

            outbox = OutboxStore(
                outbox_database_path(),
                busy_timeout_ms=outbox_busy_timeout_ms(),
            )
            resource_stack.callback(outbox.close)

            publisher = KafkaEventPublisher(
                Producer(
                    producer_config(
                        bootstrap_servers(),
                        client_id="agenticstream-unified-ingestion",
                    )
                )
            )
            resource_stack.callback(publisher.close)
            dispatcher = OutboxDispatcher(outbox, publisher)
            dispatcher.acquire_lock()
            resource_stack.callback(dispatcher.close)
            publisher.verify_topic()

            if args.once:
                run_once(connectors, outbox, dispatcher)
            else:
                run_polling(connectors, outbox, dispatcher)
    except KeyboardInterrupt:
        log.info("Unified ingestion stopped by user")
    except (
        KafkaException,
        TopicNotFoundError,
        DispatcherAlreadyRunningError,
        DeliveryError,
        BufferError,
        ValueError,
        OutboxError,
    ) as exc:
        log.error("Unified ingestion failed: %s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
