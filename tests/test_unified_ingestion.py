from contextlib import ExitStack
from types import SimpleNamespace

from ingestion.connectors.usgs import UsgsConnectorError
from ingestion.outbox import OutboxDispatcher, OutboxStore
from ingestion.producers.sample_producer import DeliveryError
from ingestion.producers import unified_ingestion
from ingestion.producers.unified_ingestion import (
    initialize_connectors,
    run_once,
    run_polling,
)


def make_event(source, event_id):
    return {
        "event_id": event_id,
        "source": source,
        "event_type": "test_event",
        "event_time": "2026-12-24T23:45:00Z",
        "payload": {
            "logical_event_id": f"{source}:{event_id}",
            "version_fingerprint": event_id,
        },
    }


class FakeMessage:
    def topic(self):
        return "data.raw"

    def partition(self):
        return 0

    def offset(self):
        return 1


class FakeConnector:
    def __init__(self, source, events=None, error=None, interval=600):
        self.source = source
        self.events = list(events or [])
        self.error = error
        self.poll_interval_seconds = interval
        self.fetch_calls = 0
        self.closed = False

    def fetch_once(self):
        self.fetch_calls += 1
        if self.error is not None:
            raise self.error
        return list(self.events)

    def close(self):
        self.closed = True


class FakePublisher:
    def __init__(self, failing_sources=()):
        self.failing_sources = set(failing_sources)
        self.published = []

    def publish(self, event):
        if event["source"] in self.failing_sources:
            raise DeliveryError("broker unavailable")
        self.published.append(event)
        return FakeMessage()


def make_outbox(tmp_path, publisher):
    outbox = OutboxStore(tmp_path / "outbox.sqlite3")
    dispatcher = OutboxDispatcher(
        outbox,
        publisher,
        random_source=lambda: 1,
    )
    dispatcher.acquire_lock()
    return outbox, dispatcher


def test_one_shot_ingests_durably_and_publishes_multiple_sources(tmp_path):
    connectors = {
        "usgs": FakeConnector("usgs", [make_event("usgs", "u1")]),
        "open_meteo": FakeConnector(
            "open_meteo",
            [
                make_event("open_meteo", "o1"),
                make_event("open_meteo", "o2"),
            ],
        ),
        "gdacs": FakeConnector("gdacs", [make_event("gdacs", "g1")]),
    }
    publisher = FakePublisher()
    outbox, dispatcher = make_outbox(tmp_path, publisher)
    try:
        results = run_once(connectors, outbox, dispatcher)

        assert {name: connector.fetch_calls for name, connector in connectors.items()} == {
            "usgs": 1,
            "open_meteo": 1,
            "gdacs": 1,
        }
        assert [event["source"] for event in publisher.published] == [
            "usgs",
            "open_meteo",
            "open_meteo",
            "gdacs",
        ]
        assert results["open_meteo"] == {
            "fetched": 2,
            "queued": 2,
            "published": 2,
            "errors": 0,
        }
        assert outbox.status_counts() == {"PUBLISHED": 4}
    finally:
        dispatcher.close()
        outbox.close()


def test_source_failure_does_not_prevent_other_sources(tmp_path):
    connectors = {
        "usgs": FakeConnector(
            "usgs",
            error=UsgsConnectorError("USGS feed unavailable"),
        ),
        "open_meteo": FakeConnector(
            "open_meteo",
            [make_event("open_meteo", "o1")],
        ),
        "gdacs": FakeConnector("gdacs", [make_event("gdacs", "g1")]),
    }
    publisher = FakePublisher()
    outbox, dispatcher = make_outbox(tmp_path, publisher)
    try:
        results = run_once(connectors, outbox, dispatcher)

        assert results["usgs"]["errors"] == 1
        assert [event["source"] for event in publisher.published] == [
            "open_meteo",
            "gdacs",
        ]
    finally:
        dispatcher.close()
        outbox.close()


def test_delivery_failure_does_not_drop_event_or_block_other_sources(tmp_path):
    connectors = {
        "usgs": FakeConnector("usgs", [make_event("usgs", "u1")]),
        "gdacs": FakeConnector("gdacs", [make_event("gdacs", "g1")]),
    }
    publisher = FakePublisher(failing_sources={"usgs"})
    outbox, dispatcher = make_outbox(tmp_path, publisher)
    try:
        results = run_once(connectors, outbox, dispatcher)

        assert results["usgs"]["errors"] == 1
        assert results["gdacs"]["published"] == 1
        assert [event["source"] for event in publisher.published] == ["gdacs"]
        assert outbox.status_counts() == {"PENDING": 1, "PUBLISHED": 1}
    finally:
        dispatcher.close()
        outbox.close()


def test_invalid_event_is_logged_without_blocking_valid_events(tmp_path, caplog):
    connectors = {
        "usgs": FakeConnector(
            "usgs",
            [None, make_event("usgs", "u1")],
        ),
    }
    publisher = FakePublisher()
    outbox, dispatcher = make_outbox(tmp_path, publisher)
    try:
        results = run_once(connectors, outbox, dispatcher)

        assert results["usgs"]["errors"] == 1
        assert results["usgs"]["published"] == 1
        assert [event["event_id"] for event in publisher.published] == ["u1"]
        assert "event_id=<invalid>" in caplog.text
    finally:
        dispatcher.close()
        outbox.close()


def test_continuous_scheduler_respects_per_source_intervals(tmp_path, monkeypatch):
    class FakeClock:
        now = 1_000.0

        def monotonic(self):
            return self.now

        def time(self):
            return self.now

    class StopAfterThreeWaits:
        def __init__(self, clock):
            self.clock = clock
            self.waited = []

        def is_set(self):
            return False

        def wait(self, timeout):
            self.waited.append(timeout)
            self.clock.now += timeout
            return len(self.waited) == 3

    clock = FakeClock()
    stop = StopAfterThreeWaits(clock)
    monkeypatch.setattr(unified_ingestion.time, "monotonic", clock.monotonic)
    fast = FakeConnector("usgs", [make_event("usgs", "u1")], interval=2)
    slow = FakeConnector("gdacs", [make_event("gdacs", "g1")], interval=5)
    publisher = FakePublisher()
    outbox, dispatcher = make_outbox(tmp_path, publisher)
    dispatcher.clock = clock.time
    try:
        run_polling(
            {"usgs": fast, "gdacs": slow},
            outbox,
            dispatcher,
            stop_event=stop,
        )

        assert fast.fetch_calls == 3
        assert slow.fetch_calls == 1
        assert stop.waited == [2, 2, 1]
    finally:
        dispatcher.close()
        outbox.close()


def test_missing_open_meteo_configuration_disables_only_that_source(
    monkeypatch,
    caplog,
):
    monkeypatch.delenv("OPEN_METEO_LOCATIONS", raising=False)

    with ExitStack() as resource_stack:
        connectors = initialize_connectors(resource_stack)

        assert set(connectors) == {"usgs", "gdacs"}
        assert "source=open_meteo" in caplog.text


def test_one_shot_main_uses_mocks_and_closes_every_resource(
    monkeypatch,
    tmp_path,
):
    class MockKafkaProducer:
        def __init__(self):
            self.sent = []
            self.flush_calls = 0

        def list_topics(self, timeout):
            return SimpleNamespace(topics={"data.raw": object()})

        def produce(self, topic, key, value, on_delivery):
            self.sent.append((topic, key, value))
            on_delivery(None, FakeMessage())

        def flush(self, timeout):
            self.flush_calls += 1
            return 0

    kafka = MockKafkaProducer()
    usgs = FakeConnector("usgs", [make_event("usgs", "u1")])
    open_meteo = FakeConnector(
        "open_meteo",
        [make_event("open_meteo", "o1")],
    )
    gdacs = FakeConnector("gdacs", [make_event("gdacs", "g1")])
    monkeypatch.setenv("AGENTICSTREAM_OUTBOX_PATH", str(tmp_path / "outbox.sqlite3"))
    monkeypatch.setattr(unified_ingestion, "UsgsConnector", lambda: usgs)
    monkeypatch.setattr(unified_ingestion, "OpenMeteoConnector", lambda: open_meteo)
    monkeypatch.setattr(unified_ingestion, "GdacsConnector", lambda: gdacs)
    monkeypatch.setattr(unified_ingestion, "Producer", lambda config: kafka)
    monkeypatch.setattr(unified_ingestion, "bootstrap_servers", lambda: "unused:9092")

    result = unified_ingestion.main(["--once"])

    assert result == 0
    assert len(kafka.sent) == 3
    assert kafka.flush_calls == 4
    assert usgs.closed and open_meteo.closed and gdacs.closed

    outbox = OutboxStore(tmp_path / "outbox.sqlite3")
    dispatcher = OutboxDispatcher(outbox, FakePublisher())
    try:
        assert outbox.status_counts() == {"PUBLISHED": 3}
        dispatcher.acquire_lock()
    finally:
        dispatcher.close()
        outbox.close()
