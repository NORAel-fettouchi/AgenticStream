from datetime import datetime, timezone
import xml.etree.ElementTree as ElementTree

import pytest

from ingestion.connectors.gdacs import (
    DEFAULT_FEED_URL,
    DEFAULT_POLL_INTERVAL_SECONDS,
    GdacsConnector,
    GdacsConnectorError,
    GdacsItemError,
    normalize_item,
)
from ingestion.http import HttpParseError, HttpRequestError, HttpStatusError
from ingestion.schemas.event import validate_event

GDACS_NAMESPACE = "http://www.gdacs.org"
WGS84_NAMESPACE = "http://www.w3.org/2003/01/geo/wgs84_pos#"
GEORSS_NAMESPACE = "http://www.georss.org/georss"
DC_NAMESPACE = "http://purl.org/dc/elements/1.1/"
RETRIEVED_AT = datetime(2026, 12, 24, 23, 45, tzinfo=timezone.utc)
MODIFIED_AT = "Thu, 24 Dec 2026 21:00:00 GMT"
PUBLISHED_AT = "Thu, 24 Dec 2026 20:45:00 GMT"


def make_item(
    *,
    event_type="EQ",
    event_id="123",
    episode_id="4",
    datemodified=MODIFIED_AT,
    pub_date=PUBLISHED_AT,
    include_optional=True,
    geo_point=True,
    georss_point=True,
    bbox="-6 -5 33 35",
    is_current="false",
):
    def field(name, value, namespace="gdacs", attributes=""):
        if value is None:
            return ""
        prefix = f"{namespace}:" if namespace else ""
        return f"<{prefix}{name}{attributes}>{value}</{prefix}{name}>"

    optional_fields = ""
    if include_optional:
        optional_fields = (
            field("eventname", "Example event")
            + field("alertlevel", "Orange")
            + field("alertscore", "2")
            + field("episodealertlevel", "Green")
            + field("episodealertscore", "1")
            + field("dateadded", "Thu, 24 Dec 2026 20:00:00 GMT")
            + field("fromdate", "Thu, 24 Dec 2026 19:00:00 GMT")
            + field("todate", "Fri, 25 Dec 2026 19:00:00 GMT")
            + field("severity", "Magnitude 5.2", attributes=' unit="M" value="5.2"')
            + field(
                "population",
                "Affected population",
                attributes=' unit="people" value="8"',
            )
            + field("vulnerability", "", attributes=' value="0"')
            + field("country", "Exampleland, Anotherland")
            + field("iso3", "EXM")
            + field("cap", "https://example.test/alert.xml")
            + field("icon", "https://example.test/icon.png")
            + field("glide", "EQ-2026-0001")
            + field("version", "1")
            + field("iscurrent", is_current)
            + field("temporary", "false")
            + field("subject", "EQ1", namespace="dc")
            + (
                '<gdacs:resources><gdacs:resource id="event_rss" version="0" '
                'source="EC-JRC" url="https://example.test/resource.xml" type="rss">'
                "<gdacs:title>Resource title</gdacs:title>"
                "<gdacs:acknowledgements>Credit GDACS</gdacs:acknowledgements>"
                "</gdacs:resource></gdacs:resources>"
            )
        )

    geo_xml = (
        "<geo:Point><geo:lat>34.0</geo:lat><geo:long>-6.0</geo:long></geo:Point>"
        if geo_point
        else ""
    )
    georss_xml = "<georss:point>34 -6</georss:point>" if georss_point else ""
    bbox_xml = field("bbox", bbox) if bbox is not None else ""

    return (
        "<item>"
        "<title>Green earthquake notification</title>"
        "<description>Example description</description>"
        "<link>https://example.test/event</link>"
        '<guid isPermaLink="false">EQ123</guid>'
        f"{field('pubDate', pub_date, namespace='')}"
        f"{field('eventtype', event_type)}"
        f"{field('eventid', event_id)}"
        f"{field('episodeid', episode_id)}"
        f"{field('datemodified', datemodified)}"
        f"{optional_fields}"
        f"{bbox_xml}{geo_xml}{georss_xml}"
        "</item>"
    )


def make_feed_xml(*items):
    return (
        f'<rss version="2.0" xmlns:gdacs="{GDACS_NAMESPACE}" '
        f'xmlns:geo="{WGS84_NAMESPACE}" xmlns:georss="{GEORSS_NAMESPACE}" '
        f'xmlns:dc="{DC_NAMESPACE}"><channel>'
        f'{"".join(items)}'
        "</channel></rss>"
    )


class FakeHttpClient:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []
        self.closed = False

    def get_xml(self, url, **kwargs):
        self.calls.append((url, kwargs))
        response = self.responses.pop(0)
        if isinstance(response, BaseException):
            raise response
        return response

    def close(self):
        self.closed = True


def parsed_item(item_xml=None, **changes):
    item_xml = item_xml or make_item(**changes)
    root = ElementTree.fromstring(make_feed_xml(item_xml))
    return root.find("./channel/item")


def test_normalize_item_maps_source_fields_and_validates_common_schema():
    event = normalize_item(parsed_item(), retrieved_at=RETRIEVED_AT)
    payload = event["payload"]

    assert event["source"] == "gdacs"
    assert event["event_type"] == "disaster_notification"
    assert event["event_time"] == "2026-12-24T21:00:00.000Z"
    assert payload["published_at"] == "2026-12-24T20:45:00.000Z"
    assert payload["active_from"] == "2026-12-24T19:00:00.000Z"
    assert payload["active_to"] == "2026-12-25T19:00:00.000Z"
    assert payload["logical_event_id"] == "gdacs:EQ:123:4"
    assert payload["hazard_type_code"] == "EQ"
    assert payload["gdacs_event_id"] == "123"
    assert payload["gdacs_episode_id"] == "4"
    assert payload["alert_level"] == "Orange"
    assert payload["alert_score"] == "2"
    assert payload["episode_alert_level"] == "Green"
    assert payload["episode_alert_score"] == "1"
    assert payload["severity"] == {
        "text": "Magnitude 5.2",
        "value": "5.2",
        "unit": "M",
    }
    assert payload["population_impact"] == {
        "text": "Affected population",
        "value": "8",
        "unit": "people",
    }
    assert payload["vulnerability"] == {"value": "0"}
    assert payload["country_text"] == "Exampleland, Anotherland"
    assert payload["iso3"] == "EXM"
    assert payload["is_current"] is False
    assert payload["is_temporary"] is False
    assert payload["source_guid"] == "EQ123"
    assert payload["guid_is_permalink"] is False
    assert payload["dc_subject"] == "EQ1"
    assert payload["source_resources"][0]["attributes"]["source"] == "EC-JRC"
    assert payload["source_resources"][0]["acknowledgements"] == "Credit GDACS"
    assert validate_event(event) == event
    assert set(event) == {
        "event_id",
        "source",
        "event_type",
        "event_time",
        "payload",
    }


def test_parser_uses_namespace_uris_instead_of_xml_prefixes():
    xml = make_feed_xml(make_item())
    xml = (
        xml.replace("xmlns:gdacs=", "xmlns:d=")
        .replace("xmlns:geo=", "xmlns:wgs=")
        .replace("xmlns:georss=", "xmlns:rs=")
        .replace("xmlns:dc=", "xmlns:dct=")
        .replace("gdacs:", "d:")
        .replace("geo:", "wgs:")
        .replace("georss:", "rs:")
        .replace("dc:", "dct:")
    )
    item = ElementTree.fromstring(xml).find("./channel/item")

    event = normalize_item(item, retrieved_at=RETRIEVED_AT)

    assert event["payload"]["hazard_type_code"] == "EQ"
    assert event["payload"]["latitude"] == 34.0
    assert event["payload"]["longitude"] == -6.0


def test_geometry_parses_wgs84_georss_and_gdacs_bbox_order():
    event = normalize_item(parsed_item(), retrieved_at=RETRIEVED_AT)

    assert event["payload"]["latitude"] == 34.0
    assert event["payload"]["longitude"] == -6.0
    assert event["payload"]["bbox"] == [-6.0, -5.0, 33.0, 35.0]
    assert event["payload"]["source_geo_point"] == {
        "latitude": "34.0",
        "longitude": "-6.0",
    }
    assert event["payload"]["source_georss_point"] == "34 -6"


def test_georss_point_is_used_when_wgs84_point_is_missing():
    item = parsed_item(geo_point=False)

    event = normalize_item(item, retrieved_at=RETRIEVED_AT)

    assert event["payload"]["latitude"] == 34.0
    assert event["payload"]["longitude"] == -6.0


def test_wgs84_point_is_used_when_georss_point_is_missing():
    item = parsed_item(georss_point=False)

    event = normalize_item(item, retrieved_at=RETRIEVED_AT)

    assert event["payload"]["latitude"] == 34.0
    assert event["payload"]["longitude"] == -6.0


def test_disagreeing_points_are_preserved_but_not_used_for_matching(caplog):
    xml = make_item().replace(
        "<georss:point>34 -6</georss:point>",
        "<georss:point>33 -6</georss:point>",
    )

    event = normalize_item(parsed_item(xml), retrieved_at=RETRIEVED_AT)

    assert "latitude" not in event["payload"]
    assert "longitude" not in event["payload"]
    assert event["payload"]["source_geo_point"]["latitude"] == "34.0"
    assert event["payload"]["source_georss_point"] == "33 -6"
    assert "representations disagree" in caplog.text


def test_invalid_optional_geometry_does_not_reject_event():
    xml = make_item().replace(
        "<georss:point>34 -6</georss:point>",
        "<georss:point>north west</georss:point>",
    ).replace(
        "<geo:lat>34.0</geo:lat>",
        "<geo:lat>95</geo:lat>",
    )

    event = normalize_item(parsed_item(xml), retrieved_at=RETRIEVED_AT)

    assert "latitude" not in event["payload"]
    assert "longitude" not in event["payload"]
    assert event["event_time"] == "2026-12-24T21:00:00.000Z"


def test_malformed_bbox_is_preserved_without_rejecting_event():
    item = parsed_item(bbox="invalid bbox")

    event = normalize_item(item, retrieved_at=RETRIEVED_AT)

    assert event["payload"]["source_bbox"] == "invalid bbox"
    assert "bbox" not in event["payload"]


def test_missing_optional_fields_are_omitted_not_fabricated():
    item = parsed_item(
        include_optional=False,
        geo_point=False,
        georss_point=False,
        bbox=None,
    )

    event = normalize_item(item, retrieved_at=RETRIEVED_AT)
    payload = event["payload"]

    assert payload["logical_event_id"] == "gdacs:EQ:123:4"
    for field in (
        "event_name",
        "alert_level",
        "severity",
        "population_impact",
        "vulnerability",
        "country_text",
        "latitude",
        "longitude",
        "bbox",
    ):
        assert field not in payload


def test_datamodified_takes_precedence_and_invalid_value_falls_back_to_pubdate(caplog):
    invalid_update = parsed_item(
        datemodified="not a date",
        pub_date="Thu, 24 Dec 2026 20:45:00 GMT",
    )

    event = normalize_item(invalid_update, retrieved_at=RETRIEVED_AT)

    assert event["event_time"] == "2026-12-24T20:45:00.000Z"
    assert "source_updated_at" not in event["payload"]
    assert "datemodified" in caplog.text


def test_pubdate_is_event_time_fallback_when_datamodified_is_absent():
    item = parsed_item(datemodified=None)

    event = normalize_item(item, retrieved_at=RETRIEVED_AT)

    assert event["event_time"] == "2026-12-24T20:45:00.000Z"
    assert event["payload"]["published_at"] == event["event_time"]
    assert "source_updated_at" not in event["payload"]


@pytest.mark.parametrize(
    "changes",
    [
        {"datemodified": None, "pub_date": None},
        {"datemodified": "not a date", "pub_date": None},
    ],
)
def test_missing_or_invalid_event_dates_reject_the_item(changes):
    with pytest.raises(GdacsItemError, match="valid gdacs:datemodified"):
        normalize_item(parsed_item(**changes), retrieved_at=RETRIEVED_AT)


@pytest.mark.parametrize(
    "changes, expected_error",
    [
        ({"event_type": None}, "gdacs:eventtype"),
        ({"event_id": None}, "gdacs:eventid"),
        ({"episode_id": None}, "gdacs:episodeid"),
    ],
)
def test_missing_identity_fields_reject_the_item(changes, expected_error):
    with pytest.raises(GdacsItemError, match=expected_error):
        normalize_item(parsed_item(**changes), retrieved_at=RETRIEVED_AT)


def test_unknown_boolean_value_is_preserved_without_filtering_item():
    event = normalize_item(
        parsed_item(is_current="unknown"),
        retrieved_at=RETRIEVED_AT,
    )

    assert event["payload"]["is_current_raw"] == "unknown"
    assert "is_current" not in event["payload"]


def test_retrieved_at_is_excluded_from_fingerprint():
    first = normalize_item(
        parsed_item(),
        retrieved_at=datetime(2026, 12, 24, 23, 45, tzinfo=timezone.utc),
    )
    second = normalize_item(
        parsed_item(),
        retrieved_at=datetime(2026, 12, 25, 0, 45, tzinfo=timezone.utc),
    )

    assert first["event_id"] == second["event_id"]
    assert (
        first["payload"]["version_fingerprint"]
        == second["payload"]["version_fingerprint"]
    )
    assert first["payload"]["retrieved_at"] != second["payload"]["retrieved_at"]


def test_update_creates_new_version_of_same_logical_event():
    original = normalize_item(parsed_item(), retrieved_at=RETRIEVED_AT)
    updated = normalize_item(
        parsed_item(datemodified="Thu, 24 Dec 2026 22:00:00 GMT"),
        retrieved_at=RETRIEVED_AT,
    )

    assert original["payload"]["logical_event_id"] == updated["payload"]["logical_event_id"]
    assert original["event_id"] != updated["event_id"]
    assert (
        original["payload"]["version_fingerprint"]
        != updated["payload"]["version_fingerprint"]
    )


def test_fetch_once_uses_shared_http_client_and_normalizes_multiple_items():
    root = ElementTree.fromstring(
        make_feed_xml(make_item(), make_item(event_id="456", episode_id="2"))
    )
    http = FakeHttpClient(root)
    connector = GdacsConnector(http_client=http)

    events = connector.fetch_once()

    assert len(events) == 2
    assert http.calls == [
        (
            DEFAULT_FEED_URL,
            {"headers": {"Accept": "application/rss+xml, application/xml"}},
        )
    ]
    assert [event["payload"]["gdacs_event_id"] for event in events] == ["123", "456"]


def test_invalid_item_does_not_block_valid_items_in_same_feed(caplog):
    root = ElementTree.fromstring(
        make_feed_xml(
            make_item(event_id=None),
            make_item(event_id="456", episode_id="2"),
        )
    )
    connector = GdacsConnector(http_client=FakeHttpClient(root))

    events = connector.fetch_once()

    assert len(events) == 1
    assert events[0]["payload"]["gdacs_event_id"] == "456"
    assert "Ignoring invalid GDACS item" in caplog.text


def test_duplicate_versions_are_returned_only_once_per_connector_instance():
    root = ElementTree.fromstring(make_feed_xml(make_item(), make_item()))
    connector = GdacsConnector(http_client=FakeHttpClient(root, root))

    first = connector.fetch_once()
    second = connector.fetch_once()

    assert len(first) == 1
    assert second == []


def test_changed_version_is_not_suppressed():
    first_root = ElementTree.fromstring(make_feed_xml(make_item()))
    revised_root = ElementTree.fromstring(
        make_feed_xml(
            make_item(
                datemodified="Thu, 24 Dec 2026 22:00:00 GMT",
                event_type="EQ",
                event_id="123",
                episode_id="4",
            )
        )
    )
    connector = GdacsConnector(http_client=FakeHttpClient(first_root, revised_root))

    original = connector.fetch_once()[0]
    revised = connector.fetch_once()[0]

    assert original["payload"]["logical_event_id"] == revised["payload"]["logical_event_id"]
    assert original["event_id"] != revised["event_id"]


def test_invalid_rss_response_is_explicit():
    connector = GdacsConnector(
        http_client=FakeHttpClient(ElementTree.fromstring("<feed />"))
    )

    with pytest.raises(GdacsConnectorError, match="RSS 2.0"):
        connector.fetch_once()


@pytest.mark.parametrize(
    "error",
    [
        HttpStatusError("GET", "www.gdacs.org", 503, 5),
        HttpRequestError("GET", "www.gdacs.org", 5, "Timeout"),
        HttpParseError("www.gdacs.org", "XML", "ParseError"),
    ],
)
def test_http_and_xml_errors_are_propagated(error):
    connector = GdacsConnector(http_client=FakeHttpClient(error))

    with pytest.raises(type(error)):
        connector.fetch_once()


def test_poll_interval_uses_environment_and_rejects_invalid_values(monkeypatch):
    monkeypatch.setenv("GDACS_POLL_INTERVAL_SECONDS", "120")
    connector = GdacsConnector(http_client=FakeHttpClient())
    assert connector.poll_interval_seconds == 120

    monkeypatch.setenv("GDACS_POLL_INTERVAL_SECONDS", "invalid")
    with pytest.raises(ValueError, match="GDACS_POLL_INTERVAL_SECONDS"):
        GdacsConnector(http_client=FakeHttpClient())


@pytest.mark.parametrize("interval", [0, -1, float("inf"), float("nan"), True])
def test_invalid_poll_interval_is_rejected(interval):
    with pytest.raises(ValueError, match="poll interval"):
        GdacsConnector(
            poll_interval_seconds=interval,
            http_client=FakeHttpClient(),
        )


def test_default_poll_interval_is_ten_minutes():
    connector = GdacsConnector(http_client=FakeHttpClient())

    assert connector.poll_interval_seconds == DEFAULT_POLL_INTERVAL_SECONDS == 600


def test_polling_yields_events_and_stops_after_configured_wait():
    class StopAfterWait:
        def __init__(self):
            self.waited = []

        def is_set(self):
            return False

        def wait(self, timeout):
            self.waited.append(timeout)
            return True

    root = ElementTree.fromstring(make_feed_xml(make_item()))
    stop = StopAfterWait()
    connector = GdacsConnector(
        poll_interval_seconds=30,
        http_client=FakeHttpClient(root),
    )

    events = list(connector.run_polling(stop_event=stop))

    assert len(events) == 1
    assert stop.waited == [30]


def test_connector_closes_only_an_owned_http_client():
    injected = FakeHttpClient()
    connector = GdacsConnector(http_client=injected)

    connector.close()

    assert not injected.closed
