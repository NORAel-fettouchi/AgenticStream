from datetime import datetime, timezone

import pytest

from ingestion.connectors.open_meteo import (
    API_ENDPOINT,
    DEFAULT_POLL_INTERVAL_SECONDS,
    HOURLY_VARIABLES,
    OpenMeteoConnector,
    OpenMeteoConnectorError,
    OpenMeteoFetchError,
    OpenMeteoLocation,
    load_locations_from_environment,
    normalize_hourly_response,
    parse_locations,
)
from ingestion.http import HttpParseError, HttpRequestError, HttpStatusError
from ingestion.schemas.event import validate_event

RETRIEVED_AT = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
UNITS = {
    "temperature_2m": "°C",
    "relative_humidity_2m": "%",
    "precipitation": "mm",
    "wind_speed_10m": "km/h",
    "weather_code": "wmo code",
}
DEFAULT_VALUES = {
    "temperature_2m": [18.5],
    "relative_humidity_2m": [62],
    "precipitation": [0.2],
    "wind_speed_10m": [14.4],
    "weather_code": [3],
}


def make_location(location_id="test-place", latitude=12.5, longitude=-4.5, name=None):
    return OpenMeteoLocation(
        location_id=location_id,
        latitude=latitude,
        longitude=longitude,
        name=name,
    )


def make_response(times=None, *, values=None, units=None):
    hourly_values = {
        variable: list(items)
        for variable, items in (values or DEFAULT_VALUES).items()
    }
    return {
        "latitude": 12.5,
        "longitude": -4.5,
        "generationtime_ms": 0.15,
        "utc_offset_seconds": 0,
        "timezone": "GMT",
        "timezone_abbreviation": "GMT",
        "elevation": 14.0,
        "hourly_units": dict(units or UNITS),
        "hourly": {
            "time": list(times or ["2026-01-02T04:00"]),
            **hourly_values,
        },
    }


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


def test_one_configured_location_fetches_hourly_forecasts_with_explicit_units():
    location = make_location(name="Example only")
    http = FakeHttpClient(make_response())
    connector = OpenMeteoConnector(locations=[location], http_client=http)

    events = connector.fetch_once()

    assert len(events) == 1
    assert http.calls[0][0] == API_ENDPOINT
    assert http.calls[0][1]["headers"] == {"Accept": "application/json"}
    assert http.calls[0][1]["params"] == {
        "latitude": 12.5,
        "longitude": -4.5,
        "hourly": ",".join(HOURLY_VARIABLES),
        "temperature_unit": "celsius",
        "wind_speed_unit": "kmh",
        "precipitation_unit": "mm",
        "timezone": "UTC",
        "forecast_days": 7,
    }


def test_fetch_location_returns_normalized_events_for_a_single_location():
    location = make_location("single")
    connector = OpenMeteoConnector(
        locations=[location],
        http_client=FakeHttpClient(make_response()),
    )

    events = connector.fetch_location(location)

    assert len(events) == 1
    assert events[0]["payload"]["location_id"] == "single"


def test_multiple_locations_are_fetched_sequentially_in_one_connector():
    first = make_location("north")
    second = make_location("south", latitude=-10, longitude=20)
    http = FakeHttpClient(make_response(), make_response())
    connector = OpenMeteoConnector(locations=[first, second], http_client=http)

    events = connector.fetch_once()

    assert len(events) == 2
    assert [call[1]["params"]["latitude"] for call in http.calls] == [12.5, -10.0]
    assert [event["payload"]["location_id"] for event in events] == ["north", "south"]


def test_location_configuration_parses_multiple_locations_and_optional_name():
    locations = parse_locations(
        '[{"location_id":"place-a","latitude":34.0,"longitude":-6.0,'
        '"name":"Example A"},{"location_id":"place-b","latitude":-10,'
        '"longitude":20}]'
    )

    assert len(locations) == 2
    assert locations[0].name == "Example A"
    assert locations[1].name is None
    assert locations[1].latitude == -10.0


def test_locations_are_required_from_environment(monkeypatch):
    monkeypatch.delenv("OPEN_METEO_LOCATIONS", raising=False)

    with pytest.raises(OpenMeteoConnectorError, match="OPEN_METEO_LOCATIONS is required"):
        load_locations_from_environment()


def test_connector_loads_explicit_locations_from_environment(monkeypatch):
    monkeypatch.setenv(
        "OPEN_METEO_LOCATIONS",
        '[{"location_id":"configured","latitude":34.0,"longitude":-6.0}]',
    )
    connector = OpenMeteoConnector(http_client=FakeHttpClient())

    assert [location.location_id for location in connector.locations] == ["configured"]


@pytest.mark.parametrize(
    "latitude,longitude",
    [
        (91, 0),
        (-91, 0),
        (0, 181),
        (0, -181),
        (float("nan"), 0),
        (0, float("inf")),
        (10**1000, 0),
        (True, 0),
    ],
)
def test_invalid_location_coordinates_are_rejected(latitude, longitude):
    with pytest.raises(OpenMeteoConnectorError):
        make_location(latitude=latitude, longitude=longitude)


@pytest.mark.parametrize(
    "raw",
    [
        "not-json",
        "{}",
        "[]",
        '[{"location_id":"a","latitude":0}]',
        '[{"location_id":"a","latitude":0,"longitude":0,"extra":1}]',
        '[{"location_id":"a","latitude":0,"longitude":0},'
        '{"location_id":"a","latitude":1,"longitude":1}]',
    ],
)
def test_invalid_location_configuration_is_rejected(raw):
    with pytest.raises(OpenMeteoConnectorError):
        parse_locations(raw)


def test_hourly_response_normalizes_all_requested_values_and_units():
    location = make_location(name="Fixture location")

    event = normalize_hourly_response(
        location,
        make_response(),
        retrieved_at=RETRIEVED_AT,
    )[0]

    assert event["source"] == "open_meteo"
    assert event["event_type"] == "weather_forecast"
    assert event["payload"]["data_kind"] == "model_forecast"
    assert event["payload"]["location_name"] == "Fixture location"
    assert event["payload"]["values"] == {
        "temperature_2m": 18.5,
        "relative_humidity_2m": 62.0,
        "precipitation": 0.2,
        "wind_speed_10m": 14.4,
        "weather_code": 3,
    }
    assert event["payload"]["units"] == UNITS
    assert validate_event(event) == event


def test_event_time_and_valid_time_are_the_same_utc_instant():
    event = normalize_hourly_response(
        make_location(),
        make_response(times=["2026-01-02T05:00+01:00"]),
        retrieved_at=RETRIEVED_AT,
    )[0]

    assert event["event_time"] == "2026-01-02T04:00:00.000Z"
    assert event["payload"]["valid_time"] == event["event_time"]


def test_naive_hourly_times_are_treated_as_utc_because_request_uses_utc():
    event = normalize_hourly_response(
        make_location(),
        make_response(times=["2026-01-02T04:00"]),
        retrieved_at=RETRIEVED_AT,
    )[0]

    assert event["event_time"] == "2026-01-02T04:00:00.000Z"


def test_retrieved_at_is_utc_and_excluded_from_fingerprint():
    first = normalize_hourly_response(
        make_location(),
        make_response(),
        retrieved_at=datetime(2026, 1, 2, 3, 4, tzinfo=timezone.utc),
    )[0]
    second = normalize_hourly_response(
        make_location(),
        make_response(),
        retrieved_at=datetime(2026, 1, 2, 4, 4, tzinfo=timezone.utc),
    )[0]

    assert first["payload"]["retrieved_at"] != second["payload"]["retrieved_at"]
    assert first["payload"]["version_fingerprint"] == second["payload"]["version_fingerprint"]
    assert first["event_id"] == second["event_id"]


def test_same_forecast_values_produce_the_same_version_id():
    first = normalize_hourly_response(
        make_location(),
        make_response(),
        retrieved_at=RETRIEVED_AT,
    )[0]
    second = normalize_hourly_response(
        make_location(),
        make_response(),
        retrieved_at=RETRIEVED_AT,
    )[0]

    assert first["event_id"] == second["event_id"]


def test_changed_forecast_values_create_a_new_version_of_the_same_slot():
    changed_values = {**DEFAULT_VALUES, "temperature_2m": [19.0]}
    original = normalize_hourly_response(
        make_location(),
        make_response(),
        retrieved_at=RETRIEVED_AT,
    )[0]
    revised = normalize_hourly_response(
        make_location(),
        make_response(values=changed_values),
        retrieved_at=RETRIEVED_AT,
    )[0]

    assert original["payload"]["logical_event_id"] == revised["payload"]["logical_event_id"]
    assert original["event_id"] != revised["event_id"]
    assert (
        original["payload"]["version_fingerprint"]
        != revised["payload"]["version_fingerprint"]
    )


def test_missing_null_weather_values_are_omitted_not_replaced_with_zero():
    values = {**DEFAULT_VALUES, "temperature_2m": [None], "precipitation": [None]}

    event = normalize_hourly_response(
        make_location(),
        make_response(values=values),
        retrieved_at=RETRIEVED_AT,
    )[0]

    assert "temperature_2m" not in event["payload"]["values"]
    assert "precipitation" not in event["payload"]["values"]
    assert event["payload"]["values"]["relative_humidity_2m"] == 62.0


@pytest.mark.parametrize(
    "variable,value",
    [
        ("temperature_2m", float("nan")),
        ("relative_humidity_2m", 101),
        ("precipitation", -0.1),
        ("wind_speed_10m", -1),
        ("weather_code", 1.5),
    ],
)
def test_invalid_individual_weather_value_is_omitted(variable, value):
    values = {**DEFAULT_VALUES, variable: [value]}

    event = normalize_hourly_response(
        make_location(),
        make_response(values=values),
        retrieved_at=RETRIEVED_AT,
    )[0]

    assert variable not in event["payload"]["values"]
    if variable != "temperature_2m":
        assert "temperature_2m" in event["payload"]["values"]


def test_hour_with_no_usable_weather_values_is_skipped():
    values = {variable: [None] for variable in HOURLY_VARIABLES}

    assert normalize_hourly_response(
        make_location(),
        make_response(values=values),
        retrieved_at=RETRIEVED_AT,
    ) == []


@pytest.mark.parametrize(
    "response",
    [
        None,
        [],
        {},
        {"hourly": {}, "hourly_units": {}},
        {"hourly": {"time": "not-a-list"}, "hourly_units": UNITS},
    ],
)
def test_invalid_response_structure_is_rejected(response):
    with pytest.raises(OpenMeteoConnectorError):
        normalize_hourly_response(
            make_location(),
            response,
            retrieved_at=RETRIEVED_AT,
        )


def test_mismatched_hourly_array_lengths_are_rejected():
    values = {**DEFAULT_VALUES, "temperature_2m": [18.5, 19.0]}

    with pytest.raises(OpenMeteoConnectorError, match="length does not match"):
        normalize_hourly_response(
            make_location(),
            make_response(values=values),
            retrieved_at=RETRIEVED_AT,
        )


def test_missing_hourly_variable_or_unit_is_rejected():
    response = make_response()
    del response["hourly"]["weather_code"]
    with pytest.raises(OpenMeteoConnectorError, match="hourly.weather_code"):
        normalize_hourly_response(
            make_location(),
            response,
            retrieved_at=RETRIEVED_AT,
        )

    response = make_response()
    del response["hourly_units"]["wind_speed_10m"]
    with pytest.raises(OpenMeteoConnectorError, match="hourly_units.wind_speed_10m"):
        normalize_hourly_response(
            make_location(),
            response,
            retrieved_at=RETRIEVED_AT,
        )


@pytest.mark.parametrize(
    "error",
    [
        HttpStatusError("GET", "api.open-meteo.com", 503, 5),
        HttpRequestError("GET", "api.open-meteo.com", 5, "Timeout"),
        HttpParseError("api.open-meteo.com", "JSON", "JSONDecodeError"),
    ],
)
def test_http_and_network_errors_are_reported_for_the_location(error):
    connector = OpenMeteoConnector(
        locations=[make_location("morocco-example")],
        http_client=FakeHttpClient(error),
    )

    with pytest.raises(OpenMeteoFetchError, match="morocco-example"):
        connector.fetch_once()


def test_one_location_failure_is_explicit_and_does_not_commit_partial_dedup_state():
    first = make_location("first")
    second = make_location("second")
    http = FakeHttpClient(make_response(), HttpStatusError("GET", "api.open-meteo.com", 503, 5))
    connector = OpenMeteoConnector(locations=[first, second], http_client=http)

    with pytest.raises(OpenMeteoFetchError, match="second"):
        connector.fetch_once()

    assert len(http.calls) == 2
    assert not connector._seen_versions


def test_repeated_forecast_versions_are_returned_only_once_in_cache_window():
    response = make_response()
    connector = OpenMeteoConnector(
        locations=[make_location()],
        http_client=FakeHttpClient(response, response),
    )

    first = connector.fetch_once()
    second = connector.fetch_once()

    assert len(first) == 1
    assert second == []


def test_connector_does_not_suppress_a_changed_forecast_version():
    changed_values = {**DEFAULT_VALUES, "temperature_2m": [19.0]}
    connector = OpenMeteoConnector(
        locations=[make_location()],
        http_client=FakeHttpClient(
            make_response(),
            make_response(values=changed_values),
        ),
    )

    original = connector.fetch_once()[0]
    revised = connector.fetch_once()[0]

    assert original["payload"]["logical_event_id"] == revised["payload"]["logical_event_id"]
    assert original["event_id"] != revised["event_id"]


def test_deduplication_cache_is_bounded(monkeypatch):
    monkeypatch.setattr(
        "ingestion.connectors.open_meteo.MAX_SEEN_VERSIONS",
        1,
    )
    response = make_response(
        times=["2026-01-02T04:00", "2026-01-02T05:00"],
        values={
            variable: [items[0], items[0]]
            for variable, items in DEFAULT_VALUES.items()
        },
    )
    connector = OpenMeteoConnector(
        locations=[make_location()],
        http_client=FakeHttpClient(response),
    )

    assert len(connector.fetch_once()) == 2
    assert len(connector._seen_versions) == 1


def test_invalid_hour_is_skipped_without_fabricating_a_time():
    event_response = make_response(
        times=["invalid-time", "2026-01-02T05:00"],
        values={
            variable: [items[0], items[0]]
            for variable, items in DEFAULT_VALUES.items()
        },
    )

    events = normalize_hourly_response(
        make_location(),
        event_response,
        retrieved_at=RETRIEVED_AT,
    )

    assert len(events) == 1
    assert events[0]["payload"]["valid_time"] == "2026-01-02T05:00:00.000Z"


def test_forecast_events_do_not_claim_model_issuance_or_observation_times():
    event = normalize_hourly_response(
        make_location(),
        make_response(),
        retrieved_at=RETRIEVED_AT,
    )[0]

    assert event["payload"]["data_kind"] == "model_forecast"
    assert "model_run_time" not in event["payload"]
    assert "forecast_issued_at" not in event["payload"]
    assert "observation_time" not in event["payload"]
    assert "generationtime_ms" not in event["payload"]


def test_event_keeps_the_existing_top_level_schema_without_kafka_fields():
    http = FakeHttpClient(make_response())
    connector = OpenMeteoConnector(
        locations=[make_location()],
        http_client=http,
    )

    event = connector.fetch_once()[0]

    assert set(event) == {
        "event_id",
        "source",
        "event_type",
        "event_time",
        "payload",
    }
    assert validate_event(event) == event
    assert len(http.calls) == 1


def test_poll_interval_uses_environment_and_rejects_invalid_values(monkeypatch):
    monkeypatch.setenv("OPEN_METEO_POLL_INTERVAL_SECONDS", "120")
    connector = OpenMeteoConnector(
        locations=[make_location()],
        http_client=FakeHttpClient(),
    )
    assert connector.poll_interval_seconds == 120

    monkeypatch.setenv("OPEN_METEO_POLL_INTERVAL_SECONDS", "invalid")
    with pytest.raises(OpenMeteoConnectorError, match="must be a number"):
        OpenMeteoConnector(
            locations=[make_location()],
            http_client=FakeHttpClient(),
        )


@pytest.mark.parametrize("interval", [0, -1, float("inf"), float("nan"), True])
def test_invalid_poll_interval_is_rejected(interval):
    with pytest.raises(OpenMeteoConnectorError, match="poll interval"):
        OpenMeteoConnector(
            locations=[make_location()],
            poll_interval_seconds=interval,
            http_client=FakeHttpClient(),
        )


def test_default_poll_interval_is_fifteen_minutes():
    connector = OpenMeteoConnector(
        locations=[make_location()],
        http_client=FakeHttpClient(),
    )

    assert connector.poll_interval_seconds == DEFAULT_POLL_INTERVAL_SECONDS == 900


def test_continuous_polling_yields_events_and_stops_after_configured_wait():
    class StopAfterWait:
        def __init__(self):
            self.waited = []

        def is_set(self):
            return False

        def wait(self, timeout):
            self.waited.append(timeout)
            return True

    stop = StopAfterWait()
    connector = OpenMeteoConnector(
        locations=[make_location()],
        poll_interval_seconds=30,
        http_client=FakeHttpClient(make_response()),
    )

    events = list(connector.run_polling(stop_event=stop))

    assert len(events) == 1
    assert stop.waited == [30]


def test_connector_closes_only_an_owned_http_client():
    injected = FakeHttpClient()
    connector = OpenMeteoConnector(
        locations=[make_location()],
        http_client=injected,
    )

    connector.close()

    assert not injected.closed
