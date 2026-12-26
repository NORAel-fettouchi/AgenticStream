from datetime import datetime, timezone
from threading import Event

import pytest

from ingestion.connectors.usgs import (
    DEFAULT_FEED_URL,
    DEFAULT_POLL_INTERVAL_SECONDS,
    UsgsConnector,
    UsgsConnectorError,
    UsgsFeatureError,
    normalize_feature,
)
from ingestion.http import HttpParseError, HttpRequestError, HttpStatusError
from ingestion.schemas.event import validate_event

ORIGIN_MILLIS = 1_700_000_000_123
UPDATED_MILLIS = 1_700_000_100_456
RETRIEVED_AT = datetime(2024, 1, 1, tzinfo=timezone.utc)


def make_feature(**changes):
    feature = {
        "type": "Feature",
        "id": "us7000example",
        "properties": {
            "mag": 4.2,
            "magType": "mww",
            "place": "10 km north of Example",
            "time": ORIGIN_MILLIS,
            "updated": UPDATED_MILLIS,
            "url": "https://earthquake.usgs.gov/earthquakes/eventpage/us7000example",
        },
        "geometry": {
            "type": "Point",
            "coordinates": [-73.9, 40.7, 12.5],
        },
    }
    for key, value in changes.items():
        if key == "properties":
            feature["properties"].update(value)
        else:
            feature[key] = value
    return feature


def make_feed(*features):
    return {"type": "FeatureCollection", "features": list(features)}


class FakeHttpClient:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []
        self.closed = False

    def get_json(self, url, **kwargs):
        self.calls.append((url, kwargs))
        response = self.responses.pop(0)
        if isinstance(response, BaseException):
            raise response
        return response

    def close(self):
        self.closed = True


def test_connector_normalizes_multiple_usgs_features():
    http = FakeHttpClient(make_feed(make_feature(), make_feature(id="us7000second")))
    connector = UsgsConnector(http_client=http)

    events = connector.fetch_once()

    assert len(events) == 2
    assert events[0]["source"] == "usgs"
    assert events[0]["event_type"] == "earthquake_observed"
    assert events[0]["event_id"].startswith("usgs:us7000example:")
    assert events[1]["payload"]["native_id"] == "us7000second"
    assert validate_event(events[0]) == events[0]
    assert http.calls[0][0] == DEFAULT_FEED_URL
    assert http.calls[0][1]["headers"] == {"Accept": "application/geo+json"}


def test_empty_feature_collection_returns_no_events():
    connector = UsgsConnector(http_client=FakeHttpClient(make_feed()))

    assert connector.fetch_once() == []


def test_malformed_json_error_from_shared_client_is_explicit():
    connector = UsgsConnector(
        http_client=FakeHttpClient(HttpParseError("earthquake.usgs.gov", "JSON", "JSONDecodeError"))
    )

    with pytest.raises(HttpParseError, match="Invalid JSON"):
        connector.fetch_once()


def test_non_feature_collection_is_rejected():
    connector = UsgsConnector(http_client=FakeHttpClient({"type": "Feature"}))

    with pytest.raises(UsgsConnectorError, match="FeatureCollection"):
        connector.fetch_once()


def test_feature_without_native_id_is_rejected():
    with pytest.raises(UsgsFeatureError, match="feature id"):
        normalize_feature(make_feature(id=None), retrieved_at=RETRIEVED_AT)


def test_feature_without_native_id_is_skipped_by_connector():
    http = FakeHttpClient(make_feed(make_feature(id=None), make_feature(id="us7000valid")))
    connector = UsgsConnector(http_client=http)

    events = connector.fetch_once()

    assert len(events) == 1
    assert events[0]["payload"]["native_id"] == "us7000valid"


def test_coordinates_keep_geojson_longitude_latitude_order():
    event = normalize_feature(make_feature(), retrieved_at=RETRIEVED_AT)

    assert event["payload"]["longitude"] == -73.9
    assert event["payload"]["latitude"] == 40.7
    assert event["payload"]["depth_km"] == 12.5


@pytest.mark.parametrize(
    "geometry",
    [
        None,
        {"type": "Point", "coordinates": []},
        {"type": "Point", "coordinates": ["west", 40.7, 12.5]},
        {"type": "Point", "coordinates": [-73.9, float("nan"), 12.5]},
        {"type": "Point", "coordinates": [181, 40.7, 12.5]},
        {"type": "Point", "coordinates": [-73.9, 91, 12.5]},
    ],
)
def test_missing_or_invalid_coordinates_reject_feature(geometry):
    with pytest.raises(UsgsFeatureError):
        normalize_feature(make_feature(geometry=geometry), retrieved_at=RETRIEVED_AT)


def test_origin_and_update_timestamps_are_converted_to_utc():
    event = normalize_feature(make_feature(), retrieved_at=RETRIEVED_AT)

    assert event["event_time"] == "2023-11-14T22:13:20.123Z"
    assert event["payload"]["source_updated_at"] == "2023-11-14T22:15:00.456Z"


@pytest.mark.parametrize("timestamp", [None, "not-a-timestamp", float("nan"), 10**1000])
def test_invalid_origin_timestamp_rejects_feature(timestamp):
    with pytest.raises(UsgsFeatureError):
        normalize_feature(
            make_feature(properties={"time": timestamp}),
            retrieved_at=RETRIEVED_AT,
        )


def test_missing_magnitude_is_omitted_without_rejecting_event():
    feature = make_feature(properties={"mag": None})

    event = normalize_feature(feature, retrieved_at=RETRIEVED_AT)

    assert "magnitude" not in event["payload"]


def test_missing_depth_is_omitted_without_rejecting_event():
    feature = make_feature(geometry={"type": "Point", "coordinates": [-73.9, 40.7]})

    event = normalize_feature(feature, retrieved_at=RETRIEVED_AT)

    assert "depth_km" not in event["payload"]
    assert event["payload"]["longitude"] == -73.9
    assert event["payload"]["latitude"] == 40.7


def test_invalid_optional_update_time_is_omitted():
    event = normalize_feature(
        make_feature(properties={"updated": "not-a-timestamp"}),
        retrieved_at=RETRIEVED_AT,
    )

    assert "source_updated_at" not in event["payload"]


@pytest.mark.parametrize(
    "error",
    [
        HttpStatusError("GET", "earthquake.usgs.gov", 503, 5),
        HttpRequestError("GET", "earthquake.usgs.gov", 5, "Timeout"),
    ],
)
def test_http_and_network_errors_are_propagated(error):
    connector = UsgsConnector(http_client=FakeHttpClient(error))

    with pytest.raises(type(error)):
        connector.fetch_once()


def test_catalog_update_creates_new_version_of_same_logical_event():
    original = normalize_feature(make_feature(), retrieved_at=RETRIEVED_AT)
    updated = normalize_feature(
        make_feature(properties={"updated": UPDATED_MILLIS + 1, "mag": 4.3}),
        retrieved_at=RETRIEVED_AT,
    )

    assert original["payload"]["logical_event_id"] == updated["payload"]["logical_event_id"]
    assert original["event_id"] != updated["event_id"]
    assert original["payload"]["version_fingerprint"] != updated["payload"]["version_fingerprint"]


def test_retrieved_at_does_not_change_version_fingerprint():
    first = normalize_feature(
        make_feature(),
        retrieved_at=datetime(2024, 1, 1, tzinfo=timezone.utc),
    )
    second = normalize_feature(
        make_feature(),
        retrieved_at=datetime(2024, 1, 2, tzinfo=timezone.utc),
    )

    assert first["event_id"] == second["event_id"]
    assert first["payload"]["version_fingerprint"] == second["payload"]["version_fingerprint"]
    assert first["payload"]["retrieved_at"] != second["payload"]["retrieved_at"]


def test_repeated_version_is_returned_only_once_per_connector_instance():
    feed = make_feed(make_feature())
    http = FakeHttpClient(feed, feed)
    connector = UsgsConnector(http_client=http)

    first = connector.fetch_once()
    second = connector.fetch_once()

    assert len(first) == 1
    assert second == []
    assert len(http.calls) == 2


def test_successive_polls_return_only_new_versions():
    http = FakeHttpClient(
        make_feed(make_feature()),
        make_feed(make_feature(), make_feature(id="us7000second")),
    )
    connector = UsgsConnector(http_client=http)

    first = connector.fetch_once()
    second = connector.fetch_once()

    assert [event["payload"]["native_id"] for event in first] == ["us7000example"]
    assert [event["payload"]["native_id"] for event in second] == ["us7000second"]


def test_configuration_can_be_overridden_by_environment(monkeypatch):
    monkeypatch.setenv("USGS_FEED_URL", "https://example.test/custom.geojson")
    monkeypatch.setenv("USGS_POLL_INTERVAL_SECONDS", "15")

    connector = UsgsConnector(http_client=FakeHttpClient(make_feed()))

    assert connector.feed_url == "https://example.test/custom.geojson"
    assert connector.poll_interval_seconds == 15


@pytest.mark.parametrize(
    "interval",
    [0, -1, float("inf"), float("nan"), "invalid", True],
)
def test_invalid_poll_interval_is_rejected(interval):
    with pytest.raises(ValueError, match="poll interval"):
        UsgsConnector(poll_interval_seconds=interval, http_client=FakeHttpClient())


def test_polling_waits_configured_interval_and_stops_cleanly():
    class StopOnWait:
        def __init__(self):
            self.waited = []

        def is_set(self):
            return False

        def wait(self, timeout):
            self.waited.append(timeout)
            return True

    http = FakeHttpClient(make_feed())
    connector = UsgsConnector(
        poll_interval_seconds=3,
        http_client=http,
    )
    stop = StopOnWait()

    connector.run_polling(stop_event=stop)

    assert len(http.calls) == 1
    assert stop.waited == [3]


def test_polling_logs_no_configured_url_secrets(caplog):
    class StopOnWait:
        def is_set(self):
            return False

        def wait(self, timeout):
            return True

    secret_url = "https://example.test/feed?token=do-not-log"
    connector = UsgsConnector(
        feed_url=secret_url,
        http_client=FakeHttpClient(make_feed()),
    )

    connector.run_polling(stop_event=StopOnWait())

    assert "do-not-log" not in caplog.text
    assert secret_url not in caplog.text


def test_poll_interval_default_is_one_minute():
    connector = UsgsConnector(http_client=FakeHttpClient(make_feed()))

    assert connector.poll_interval_seconds == DEFAULT_POLL_INTERVAL_SECONDS == 60
