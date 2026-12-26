import json
import math

import pytest

from streaming.usgs_event_windows import (
    OTHER_SOURCE_ROUTE,
    REJECTED_ROUTE,
    USGS_ROUTE,
    UsgsEventWindowSettings,
    UsgsWindowError,
    classify_valid_record,
    format_late_observation,
    format_window_count,
    is_window_late,
    load_usgs_window_settings,
    observation_tuple,
    usgs_zone_id,
    watermark_for_max_timestamp_ms,
    window_bounds_ms,
)


def normalized_record(source="usgs", latitude=40.7, longitude=-73.9):
    event = {
        "event_id": "sample:event:version",
        "source": source,
        "event_type": {
            "usgs": "earthquake_observed",
            "gdacs": "disaster_notification",
            "open_meteo": "weather_forecast",
        }[source],
        "event_time": "2026-12-25T12:00:00Z",
        "payload": {
            "latitude": latitude,
            "longitude": longitude,
            "valid_time": "2027-01-01T00:00:00Z",
        },
    }
    return json.dumps(
        {
            "event": event,
            "event_time": {
                "original": event["event_time"],
                "utc": event["event_time"],
                "epoch_millis": 1_798_200_000_000,
            },
        }
    )


def test_window_settings_have_lightweight_defaults_and_environment_overrides():
    defaults = load_usgs_window_settings({})
    configured = load_usgs_window_settings(
        {
            "USGS_OUT_OF_ORDER_SECONDS": "240",
            "USGS_IDLE_TIMEOUT_SECONDS": "90",
            "USGS_WINDOW_MINUTES": "10",
            "USGS_GEO_CELL_DEGREES": "0.5",
        }
    )

    assert defaults == UsgsEventWindowSettings()
    assert defaults.out_of_order_seconds == 300
    assert defaults.idle_timeout_seconds == 120
    assert defaults.window_minutes == 5
    assert defaults.geo_cell_degrees == 1.0
    assert configured == UsgsEventWindowSettings(240, 90, 10, 0.5)


@pytest.mark.parametrize(
    "environment,reason",
    [
        ({"USGS_OUT_OF_ORDER_SECONDS": "five"}, "must be an integer"),
        ({"USGS_OUT_OF_ORDER_SECONDS": "-1"}, "non-negative"),
        ({"USGS_IDLE_TIMEOUT_SECONDS": "0"}, "positive"),
        ({"USGS_WINDOW_MINUTES": "0"}, "positive"),
        ({"USGS_GEO_CELL_DEGREES": "nan"}, "finite"),
        ({"USGS_GEO_CELL_DEGREES": "181"}, "in \\(0, 180\\]"),
    ],
)
def test_invalid_window_settings_fail_explicitly(environment, reason):
    with pytest.raises(ValueError, match=reason):
        load_usgs_window_settings(environment)


@pytest.mark.parametrize(
    "latitude,longitude,expected",
    [
        (40.7, -73.9, "lat_40_lon_-74"),
        (-0.1, -0.1, "lat_-1_lon_-1"),
        (-90, -180, "lat_-90_lon_-180"),
        (90, 180, "lat_90_lon_-180"),
    ],
)
def test_wgs84_coordinates_map_to_deterministic_grid_cells(
    latitude,
    longitude,
    expected,
):
    assert usgs_zone_id(latitude, longitude) == expected


@pytest.mark.parametrize(
    "latitude,longitude",
    [
        (None, 0),
        (0, "west"),
        (True, 0),
        (float("nan"), 0),
        (0, float("inf")),
        (91, 0),
        (0, 181),
        (10**1000, 0),
    ],
)
def test_invalid_coordinates_are_rejected_without_raising_from_router(
    latitude,
    longitude,
):
    record = normalized_record(latitude=latitude, longitude=longitude)

    route, encoded = classify_valid_record(record)
    rejected = json.loads(encoded)

    assert route == REJECTED_ROUTE
    assert "latitude" in rejected["reason"] or "longitude" in rejected["reason"]
    assert rejected["event_id"] == "sample:event:version"
    assert len(rejected["raw_sha256"]) == 64


def test_only_usgs_events_are_routed_to_the_watermark_window_stream():
    usgs_record = normalized_record()
    forecast_record = normalized_record(source="open_meteo")
    gdacs_record = normalized_record(source="gdacs")

    route, encoded = classify_valid_record(usgs_record)
    assert route == USGS_ROUTE
    zone_id, event_time_ms, event_id, original, count = observation_tuple(encoded)
    assert zone_id == "lat_40_lon_-74"
    assert event_time_ms == 1_798_200_000_000
    assert event_id == "sample:event:version"
    assert original == usgs_record
    assert count == 1

    assert classify_valid_record(forecast_record) == (
        OTHER_SOURCE_ROUTE,
        forecast_record,
    )
    assert classify_valid_record(gdacs_record) == (
        OTHER_SOURCE_ROUTE,
        gdacs_record,
    )


def test_five_minute_watermark_accepts_reordering_until_window_closes():
    first_window_start = 0
    first_window_end = 5 * 60_000
    max_timestamp = 10 * 60_000
    watermark = watermark_for_max_timestamp_ms(max_timestamp)

    assert watermark == first_window_end - 1
    assert not is_window_late(watermark - 1, first_window_end)
    assert is_window_late(watermark, first_window_end)
    assert not is_window_late(
        watermark,
        first_window_end + 5 * 60_000,
    )
    assert window_bounds_ms(2 * 60_000) == (
        first_window_start,
        first_window_end,
    )


def test_tumbling_window_boundaries_are_half_open_and_epoch_aligned():
    assert window_bounds_ms(299_999) == (0, 300_000)
    assert window_bounds_ms(300_000) == (300_000, 600_000)
    assert window_bounds_ms(600_000, window_minutes=10) == (
        600_000,
        1_200_000,
    )


def test_window_count_output_has_utc_bounds_and_count():
    output = json.loads(
        format_window_count(
            "lat_40_lon_-74",
            1_798_200_000_000,
            1_798_200_300_000,
            3,
        )
    )

    assert output == {
        "source": "usgs",
        "event_type": "earthquake_count_by_zone",
        "zone_id": "lat_40_lon_-74",
        "window_start_utc": "2026-12-25T12:00:00.000Z",
        "window_end_utc_exclusive": "2026-12-25T12:05:00.000Z",
        "event_count": 3,
    }


def test_late_event_formatter_keeps_event_and_timestamp_observable():
    source_record = normalized_record()
    observation = observation_tuple(
        classify_valid_record(source_record)[1]
    )

    output = json.loads(format_late_observation(observation))

    assert "after its USGS event-time window closed" in output["reason"]
    assert output["zone_id"] == "lat_40_lon_-74"
    assert output["event_id"] == "sample:event:version"
    assert output["event"]["payload"]["latitude"] == 40.7
    assert output["event_time_utc"] == "2026-12-25T12:00:00Z"


def test_rejects_invalid_observation_and_window_shapes():
    with pytest.raises(UsgsWindowError, match="invalid shape"):
        observation_tuple('["zone", true, "id", "record"]')
    with pytest.raises(ValueError, match="positive integer"):
        format_window_count("lat_0_lon_0", 0, 300_000, 0)
    with pytest.raises(ValueError, match="integer"):
        watermark_for_max_timestamp_ms(True)


def test_zone_size_can_be_tuned_without_changing_source_coordinates():
    assert usgs_zone_id(40.7, -73.9, cell_degrees=0.5) == "lat_81_lon_-148"
    with pytest.raises(UsgsWindowError, match="cell size"):
        usgs_zone_id(40, 40, cell_degrees=math.inf)
    with pytest.raises(UsgsWindowError, match="cell size"):
        usgs_zone_id(40, 40, cell_degrees="1")
