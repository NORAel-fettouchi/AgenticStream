"""Exclusive Kafka dispatcher and retry handling for SQLite outbox records."""

from __future__ import annotations

import logging
import math
import os
import random
import time
from pathlib import Path

from confluent_kafka import KafkaException

from ingestion.outbox.store import OutboxStore
from ingestion.producers.sample_producer import (
    DeliveryError,
    KafkaEventPublisher,
)
from ingestion.schemas.event import EventValidationError

log = logging.getLogger("outbox_dispatcher")

DEFAULT_RETRY_BASE_SECONDS = 1.0
DEFAULT_RETRY_MAX_SECONDS = 300.0
DEFAULT_BATCH_SIZE = 100


class DispatcherAlreadyRunningError(RuntimeError):
    """Another process already owns the exclusive outbox dispatcher lock."""


class DispatcherLock:
    """Hold an OS-level exclusive file lock for one dispatcher's lifetime."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self._file = None

    def acquire(self) -> None:
        """Acquire a non-blocking exclusive lock, refusing a second dispatcher."""
        if self._file is not None:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        file_handle = self.path.open("a+b")
        try:
            file_handle.seek(0, os.SEEK_END)
            if file_handle.tell() == 0:
                file_handle.write(b"\0")
                file_handle.flush()
            file_handle.seek(0)
            if os.name == "nt":
                import msvcrt

                try:
                    msvcrt.locking(file_handle.fileno(), msvcrt.LK_NBLCK, 1)
                except OSError as exc:
                    raise DispatcherAlreadyRunningError(
                        "another outbox dispatcher holds the lock"
                    ) from exc
            else:
                import fcntl

                try:
                    fcntl.flock(file_handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError as exc:
                    raise DispatcherAlreadyRunningError(
                        "another outbox dispatcher holds the lock"
                    ) from exc
            self._file = file_handle
        except Exception:
            file_handle.close()
            raise

    def release(self) -> None:
        """Release the OS lock and close its descriptor."""
        if self._file is None:
            return
        try:
            self._file.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(self._file.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(self._file.fileno(), fcntl.LOCK_UN)
        finally:
            self._file.close()
            self._file = None

    @property
    def is_acquired(self) -> bool:
        return self._file is not None


class OutboxDispatcher:
    """Publish due PENDING rows and persist acknowledgements or retry metadata."""

    def __init__(
        self,
        store: OutboxStore,
        publisher: KafkaEventPublisher,
        *,
        retry_base_seconds: float = DEFAULT_RETRY_BASE_SECONDS,
        retry_max_seconds: float = DEFAULT_RETRY_MAX_SECONDS,
        batch_size: int = DEFAULT_BATCH_SIZE,
        random_source=random.random,
        clock=time.time,
    ) -> None:
        if (
            not math.isfinite(retry_base_seconds)
            or retry_base_seconds <= 0
            or not math.isfinite(retry_max_seconds)
            or retry_max_seconds < retry_base_seconds
        ):
            raise ValueError("retry bounds must be finite and positive")
        if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size < 1:
            raise ValueError("batch_size must be a positive integer")
        self.store = store
        self.publisher = publisher
        self.retry_base_seconds = retry_base_seconds
        self.retry_max_seconds = retry_max_seconds
        self.batch_size = batch_size
        self.random_source = random_source
        self.clock = clock
        self.lock = DispatcherLock(f"{store.path}.dispatcher.lock")

    def acquire_lock(self) -> None:
        """Acquire the single-dispatcher lock before dispatch begins."""
        self.lock.acquire()

    def _retry_delay(self, attempt_number: int) -> float:
        exponent = min(max(0, attempt_number - 1), 60)
        cap = min(
            self.retry_max_seconds,
            self.retry_base_seconds * (2**exponent),
        )
        jitter = min(1.0, max(0.0, self.random_source()))
        return cap * (0.5 + 0.5 * jitter)

    def dispatch_pending(self) -> dict[str, object]:
        """Dispatch all currently due records in bounded batches."""
        if not self.lock.is_acquired:
            raise RuntimeError("dispatcher lock must be acquired before publishing")

        attempted = 0
        published = 0
        failed = 0
        by_source: dict[str, dict[str, int]] = {}

        while True:
            records = self.store.fetch_pending(
                self.batch_size,
                now=self.clock(),
            )
            if not records:
                break

            for record in records:
                attempted += 1
                source_result = by_source.setdefault(
                    record.source,
                    {"attempted": 0, "published": 0, "failed": 0},
                )
                source_result["attempted"] += 1
                try:
                    message = self.publisher.publish(record.event)
                except (
                    KafkaException,
                    DeliveryError,
                    EventValidationError,
                    BufferError,
                ) as exc:
                    attempt_number = record.attempts + 1
                    delay = self._retry_delay(attempt_number)
                    attempts = self.store.schedule_retry(
                        record.event_id,
                        f"{type(exc).__name__}: {exc}",
                        delay,
                        now=self.clock(),
                    )
                    failed += 1
                    source_result["failed"] += 1
                    log.error(
                        "Outbox delivery failed: event_id=%s source=%s "
                        "attempt=%d retry_in_seconds=%.3f error=%s",
                        record.event_id,
                        record.source,
                        attempts,
                        delay,
                        exc,
                    )
                    continue

                marked = self.store.mark_published(
                    record.event_id,
                    topic=message.topic(),
                    partition=message.partition(),
                    offset=message.offset(),
                )
                if not marked:
                    raise RuntimeError(
                        "outbox event was not pending after Kafka acknowledgement: "
                        f"{record.event_id}"
                    )
                published += 1
                source_result["published"] += 1
                log.info(
                    "Outbox event published: event_id=%s source=%s topic=%s "
                    "partition=%d offset=%d",
                    record.event_id,
                    record.source,
                    message.topic(),
                    message.partition(),
                    message.offset(),
                )

        return {
            "attempted": attempted,
            "published": published,
            "failed": failed,
            "by_source": by_source,
        }

    def seconds_until_next_attempt(self) -> float | None:
        """Return the persisted delay until another PENDING row is due."""
        return self.store.seconds_until_next_attempt(now=self.clock())

    def close(self) -> None:
        """Release the exclusive dispatcher lock."""
        self.lock.release()
