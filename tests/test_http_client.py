from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from unittest.mock import call, patch

import pytest
import requests

from ingestion.http.client import (
    HttpClient,
    HttpClientConfig,
    HttpParseError,
    HttpRequestError,
    HttpStatusError,
)


class FakeResponse:
    def __init__(self, status_code=200, content=b"", headers=None):
        self.status_code = status_code
        self.content = content
        self.headers = headers or {}
        self.closed = False

    def json(self):
        return requests.Response.json(self.as_response())

    def close(self):
        self.closed = True

    def as_response(self):
        response = requests.Response()
        response.status_code = self.status_code
        response._content = self.content
        response.headers = self.headers
        return response


class FakeSession:
    def __init__(self, *outcomes):
        self.outcomes = list(outcomes)
        self.calls = []
        self.closed = False

    def request(self, method, url, *, params, headers, timeout):
        self.calls.append({
            "method": method,
            "url": url,
            "params": params,
            "headers": headers,
            "timeout": timeout,
        })
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    def close(self):
        self.closed = True


def config(max_attempts=5):
    return HttpClientConfig(max_attempts=max_attempts)


def test_json_200_returns_parsed_body_and_uses_default_timeouts():
    session = FakeSession(FakeResponse(content=b'{"ok": true}'))
    client = HttpClient(config(), session)

    assert client.get_json("https://example.test/events") == {"ok": True}
    assert session.calls[0]["timeout"] == (5.0, 20.0)


def test_invalid_explicit_timeout_is_rejected():
    session = FakeSession()
    client = HttpClient(config(), session)

    with pytest.raises(ValueError, match="timeout"):
        client.request("GET", "https://example.test/events", timeout=())

    assert not session.calls


def test_404_is_permanent_and_does_not_retry():
    session = FakeSession(FakeResponse(status_code=404))
    client = HttpClient(config(), session)

    with pytest.raises(HttpStatusError) as error:
        client.request("GET", "https://example.test/missing")

    assert error.value.status_code == 404
    assert error.value.attempts == 1
    assert len(session.calls) == 1


def test_500_retries_then_returns_success():
    session = FakeSession(
        FakeResponse(status_code=500),
        FakeResponse(content=b'{"ok": true}'),
    )
    client = HttpClient(config(), session)

    with patch("ingestion.http.client.time.sleep") as sleep:
        result = client.get_json("https://example.test/events")

    assert result == {"ok": True}
    assert len(session.calls) == 2
    sleep.assert_called_once()


def test_backoff_grows_exponentially_with_full_jitter():
    session = FakeSession(
        FakeResponse(status_code=500),
        FakeResponse(status_code=503),
        FakeResponse(content=b'{"ok": true}'),
    )
    client = HttpClient(config(max_attempts=3), session)

    with (
        patch("ingestion.http.client.random.uniform", side_effect=lambda low, high: high) as jitter,
        patch("ingestion.http.client.time.sleep") as sleep,
    ):
        assert client.get_json("https://example.test/events") == {"ok": True}

    assert jitter.call_args_list == [call(0.0, 1.0), call(0.0, 2.0)]
    assert sleep.call_args_list == [call(1.0), call(2.0)]


def test_429_honors_retry_after_seconds():
    session = FakeSession(
        FakeResponse(status_code=429, headers={"Retry-After": "7"}),
        FakeResponse(content=b'{"ok": true}'),
    )
    client = HttpClient(config(), session)

    with patch("ingestion.http.client.time.sleep") as sleep:
        assert client.get_json("https://example.test/events") == {"ok": True}

    sleep.assert_called_once_with(7.0)


def test_429_honors_retry_after_http_date():
    retry_at = datetime.now(timezone.utc) + timedelta(seconds=30)
    session = FakeSession(
        FakeResponse(
            status_code=429,
            headers={"Retry-After": format_datetime(retry_at, usegmt=True)},
        ),
        FakeResponse(content=b'{"ok": true}'),
    )
    client = HttpClient(config(), session)

    with patch("ingestion.http.client.time.sleep") as sleep:
        assert client.get_json("https://example.test/events") == {"ok": True}

    delay = sleep.call_args.args[0]
    assert 0 <= delay <= 30


def test_connection_error_retries():
    session = FakeSession(
        requests.ConnectionError("connection failed"),
        FakeResponse(content=b'{"ok": true}'),
    )
    client = HttpClient(config(), session)

    with patch("ingestion.http.client.time.sleep"):
        assert client.get_json("https://example.test/events") == {"ok": True}

    assert len(session.calls) == 2


def test_invalid_json_raises_explicit_parse_error():
    session = FakeSession(FakeResponse(content=b"{invalid"))
    client = HttpClient(config(), session)

    with pytest.raises(HttpParseError, match="Invalid JSON"):
        client.get_json("https://example.test/events")

    assert len(session.calls) == 1


def test_invalid_xml_raises_explicit_parse_error():
    session = FakeSession(FakeResponse(content=b"<feed><entry></feed>"))
    client = HttpClient(config(), session)

    with pytest.raises(HttpParseError, match="Invalid XML"):
        client.get_xml("https://example.test/feed.xml")


def test_valid_xml_returns_root_element():
    session = FakeSession(FakeResponse(content=b"<feed><entry /></feed>"))
    client = HttpClient(config(), session)

    root = client.get_xml("https://example.test/feed.xml")

    assert root.tag == "feed"
    assert root.find("entry") is not None


def test_max_attempts_are_bounded_for_server_errors():
    session = FakeSession(
        FakeResponse(status_code=503),
        FakeResponse(status_code=503),
        FakeResponse(status_code=503),
    )
    client = HttpClient(config(max_attempts=3), session)

    with patch("ingestion.http.client.time.sleep"):
        with pytest.raises(HttpStatusError) as error:
            client.request("GET", "https://example.test/events")

    assert error.value.attempts == 3
    assert len(session.calls) == 3


def test_timeout_retries_then_raises_request_error():
    session = FakeSession(
        requests.Timeout("request timed out"),
        requests.Timeout("request timed out"),
    )
    client = HttpClient(config(max_attempts=2), session)

    with patch("ingestion.http.client.time.sleep"):
        with pytest.raises(HttpRequestError) as error:
            client.request("GET", "https://example.test/events")

    assert error.value.attempts == 2
    assert error.value.reason == "Timeout"
    assert len(session.calls) == 2


def test_network_exhaustion_raises_request_error():
    session = FakeSession(
        requests.ConnectionError("offline"),
        requests.ConnectionError("offline"),
    )
    client = HttpClient(config(max_attempts=2), session)

    with patch("ingestion.http.client.time.sleep"):
        with pytest.raises(HttpRequestError):
            client.request("GET", "https://example.test/events")

    assert len(session.calls) == 2


def test_secrets_in_query_are_not_in_errors_or_logs(caplog):
    secret_url = "https://example.test/events?api_key=do-not-log"
    session = FakeSession(FakeResponse(status_code=403))
    client = HttpClient(config(), session)

    with pytest.raises(HttpStatusError) as error:
        client.request("GET", secret_url)

    assert "do-not-log" not in str(error.value)
    assert "do-not-log" not in caplog.text


def test_environment_configuration_is_read_and_validated(monkeypatch):
    monkeypatch.setenv("HTTP_CONNECT_TIMEOUT_SECONDS", "3")
    monkeypatch.setenv("HTTP_READ_TIMEOUT_SECONDS", "18")
    monkeypatch.setenv("HTTP_MAX_ATTEMPTS", "4")

    settings = HttpClientConfig.from_env()

    assert settings.connect_timeout_seconds == 3
    assert settings.read_timeout_seconds == 18
    assert settings.max_attempts == 4

    monkeypatch.setenv("HTTP_MAX_ATTEMPTS", "many")
    with pytest.raises(ValueError, match="HTTP_MAX_ATTEMPTS"):
        HttpClientConfig.from_env()
