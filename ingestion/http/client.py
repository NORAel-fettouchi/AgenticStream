"""Reusable HTTP client with bounded retries for ingestion connectors."""

from __future__ import annotations

import logging
import math
import os
import random
import time
import xml.etree.ElementTree as ElementTree
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Mapping, Protocol
from urllib.parse import urlsplit

import requests

log = logging.getLogger(__name__)

DEFAULT_CONNECT_TIMEOUT_SECONDS = 5.0
DEFAULT_READ_TIMEOUT_SECONDS = 20.0
DEFAULT_MAX_ATTEMPTS = 5
DEFAULT_BACKOFF_BASE_SECONDS = 1.0
DEFAULT_BACKOFF_MAX_SECONDS = 30.0


class HttpClientError(Exception):
    """Base exception for HTTP request and response failures."""


class HttpRequestError(HttpClientError):
    """A request failed because of a network or configuration error."""

    def __init__(self, method: str, host: str, attempts: int, reason: str):
        self.method = method
        self.host = host
        self.attempts = attempts
        self.reason = reason
        super().__init__(
            f"{method} request to {host} failed after {attempts} "
            f"attempt(s): {reason}"
        )


class HttpStatusError(HttpClientError):
    """The server returned an HTTP status that the client will not retry."""

    def __init__(self, method: str, host: str, status_code: int, attempts: int):
        self.method = method
        self.host = host
        self.status_code = status_code
        self.attempts = attempts
        super().__init__(
            f"{method} request to {host} returned HTTP {status_code} "
            f"after {attempts} attempt(s)"
        )


class HttpParseError(HttpClientError):
    """A successful HTTP response could not be parsed as the requested format."""

    def __init__(self, host: str, format_name: str, reason: str):
        self.host = host
        self.format_name = format_name
        self.reason = reason
        super().__init__(f"Invalid {format_name} response from {host}: {reason}")


class _Session(Protocol):
    def request(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, Any] | None,
        headers: Mapping[str, str] | None,
        timeout: tuple[float, float],
    ) -> requests.Response: ...

    def close(self) -> None: ...


@dataclass(frozen=True)
class HttpClientConfig:
    """Timeout and retry settings for :class:`HttpClient`."""

    connect_timeout_seconds: float = DEFAULT_CONNECT_TIMEOUT_SECONDS
    read_timeout_seconds: float = DEFAULT_READ_TIMEOUT_SECONDS
    max_attempts: int = DEFAULT_MAX_ATTEMPTS
    backoff_base_seconds: float = DEFAULT_BACKOFF_BASE_SECONDS
    backoff_max_seconds: float = DEFAULT_BACKOFF_MAX_SECONDS

    def __post_init__(self) -> None:
        positive_values = (
            ("connect_timeout_seconds", self.connect_timeout_seconds),
            ("read_timeout_seconds", self.read_timeout_seconds),
        )
        for name, value in positive_values:
            if not math.isfinite(value) or value <= 0:
                raise ValueError(f"{name} must be a finite positive number")

        non_negative_values = (
            ("backoff_base_seconds", self.backoff_base_seconds),
            ("backoff_max_seconds", self.backoff_max_seconds),
        )
        for name, value in non_negative_values:
            if not math.isfinite(value) or value < 0:
                raise ValueError(f"{name} must be a finite non-negative number")

        if not isinstance(self.max_attempts, int) or self.max_attempts < 1:
            raise ValueError("max_attempts must be an integer greater than zero")

    @classmethod
    def from_env(cls) -> HttpClientConfig:
        """Load settings from environment variables, rejecting invalid values."""
        return cls(
            connect_timeout_seconds=_env_float(
                "HTTP_CONNECT_TIMEOUT_SECONDS",
                DEFAULT_CONNECT_TIMEOUT_SECONDS,
            ),
            read_timeout_seconds=_env_float(
                "HTTP_READ_TIMEOUT_SECONDS",
                DEFAULT_READ_TIMEOUT_SECONDS,
            ),
            max_attempts=_env_int(
                "HTTP_MAX_ATTEMPTS",
                DEFAULT_MAX_ATTEMPTS,
            ),
            backoff_base_seconds=_env_float(
                "HTTP_BACKOFF_BASE_SECONDS",
                DEFAULT_BACKOFF_BASE_SECONDS,
            ),
            backoff_max_seconds=_env_float(
                "HTTP_BACKOFF_MAX_SECONDS",
                DEFAULT_BACKOFF_MAX_SECONDS,
            ),
        )


def _env_float(name: str, default: float) -> float:
    value = os.getenv(name)
    if value is None:
        return default
    try:
        return float(value)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number") from exc


def _env_int(name: str, default: int) -> int:
    value = os.getenv(name)
    if value is None:
        return default
    try:
        return int(value)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc


def _host_from_url(url: str) -> str:
    """Return only the hostname so credentials, paths, and query values stay private."""
    try:
        return urlsplit(url).hostname or "<unknown-host>"
    except ValueError:
        return "<invalid-host>"


def _retry_after_seconds(value: str | None) -> float | None:
    """Parse Retry-After delta-seconds or HTTP-date; return None if invalid."""
    if not value:
        return None

    try:
        seconds = float(value)
    except ValueError:
        try:
            retry_at = parsedate_to_datetime(value)
        except (TypeError, ValueError, OverflowError):
            return None
        if retry_at.tzinfo is None:
            retry_at = retry_at.replace(tzinfo=timezone.utc)
        seconds = (retry_at - datetime.now(timezone.utc)).total_seconds()

    if not math.isfinite(seconds):
        return None
    return max(0.0, seconds)


class HttpClient:
    """Make HTTP requests with timeouts, retries, and safe diagnostics."""

    def __init__(
        self,
        config: HttpClientConfig | None = None,
        session: _Session | None = None,
    ) -> None:
        self.config = config or HttpClientConfig.from_env()
        self._session = session or requests.Session()

    def close(self) -> None:
        """Close the underlying HTTP session."""
        self._session.close()

    def __enter__(self) -> HttpClient:
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()

    def request(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: tuple[float, float] | None = None,
    ) -> requests.Response:
        """Send a request and retry only transient network and HTTP failures."""
        method = method.upper()
        host = _host_from_url(url)
        request_timeout = (
            timeout
            if timeout is not None
            else (
                self.config.connect_timeout_seconds,
                self.config.read_timeout_seconds,
            )
        )
        self._validate_timeout(request_timeout)

        for attempt in range(1, self.config.max_attempts + 1):
            try:
                response = self._session.request(
                    method,
                    url,
                    params=params,
                    headers=headers,
                    timeout=request_timeout,
                )
            except (requests.Timeout, requests.ConnectionError) as exc:
                if attempt == self.config.max_attempts:
                    log.error(
                        "HTTP request exhausted retries: method=%s host=%s "
                        "attempts=%d error=%s",
                        method,
                        host,
                        attempt,
                        type(exc).__name__,
                    )
                    raise HttpRequestError(
                        method,
                        host,
                        attempt,
                        type(exc).__name__,
                    ) from None

                self._wait_before_retry(
                    method=method,
                    host=host,
                    attempt=attempt,
                    reason=type(exc).__name__,
                )
                continue
            except requests.RequestException as exc:
                log.error(
                    "Permanent HTTP request failure: method=%s host=%s error=%s",
                    method,
                    host,
                    type(exc).__name__,
                )
                raise HttpRequestError(
                    method,
                    host,
                    attempt,
                    type(exc).__name__,
                ) from None

            status_code = response.status_code
            retryable_status = (
                status_code == 429 or 500 <= status_code <= 599
            )
            if retryable_status:
                if attempt == self.config.max_attempts:
                    response.close()
                    log.error(
                        "HTTP request exhausted retries: method=%s host=%s "
                        "status=%d attempts=%d",
                        method,
                        host,
                        status_code,
                        attempt,
                    )
                    raise HttpStatusError(method, host, status_code, attempt)

                retry_after = (
                    _retry_after_seconds(response.headers.get("Retry-After"))
                    if status_code == 429
                    else None
                )
                response.close()
                self._wait_before_retry(
                    method=method,
                    host=host,
                    attempt=attempt,
                    reason=f"HTTP {status_code}",
                    delay=retry_after,
                )
                continue

            if 400 <= status_code <= 499:
                response.close()
                log.error(
                    "Permanent HTTP response: method=%s host=%s status=%d",
                    method,
                    host,
                    status_code,
                )
                raise HttpStatusError(method, host, status_code, attempt)

            return response

        raise AssertionError("request retry loop exited unexpectedly")

    def get_json(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: tuple[float, float] | None = None,
    ) -> Any:
        """GET and parse a JSON response, raising an explicit parse error."""
        response = self.request(
            "GET",
            url,
            params=params,
            headers=headers,
            timeout=timeout,
        )
        try:
            return response.json()
        except ValueError as exc:
            host = _host_from_url(url)
            log.error("Invalid JSON response: host=%s", host)
            raise HttpParseError(host, "JSON", type(exc).__name__) from None
        finally:
            response.close()

    def get_xml(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: tuple[float, float] | None = None,
    ) -> ElementTree.Element:
        """GET and parse an XML response, raising an explicit parse error."""
        response = self.request(
            "GET",
            url,
            params=params,
            headers=headers,
            timeout=timeout,
        )
        try:
            return ElementTree.fromstring(response.content)
        except ElementTree.ParseError as exc:
            host = _host_from_url(url)
            log.error("Invalid XML response: host=%s", host)
            raise HttpParseError(host, "XML", str(exc)) from None
        finally:
            response.close()

    @staticmethod
    def _validate_timeout(timeout: tuple[float, float]) -> None:
        if (
            len(timeout) != 2
            or any(not math.isfinite(value) or value <= 0 for value in timeout)
        ):
            raise ValueError("timeout must contain two finite positive numbers")

    def _wait_before_retry(
        self,
        *,
        method: str,
        host: str,
        attempt: int,
        reason: str,
        delay: float | None = None,
    ) -> None:
        if delay is None:
            backoff_ceiling = min(
                self.config.backoff_max_seconds,
                self.config.backoff_base_seconds * (2 ** (attempt - 1)),
            )
            delay = random.uniform(0.0, backoff_ceiling)

        log.warning(
            "Retrying HTTP request: method=%s host=%s attempt=%d "
            "max_attempts=%d reason=%s delay_seconds=%.3f",
            method,
            host,
            attempt,
            self.config.max_attempts,
            reason,
            delay,
        )
        time.sleep(delay)
