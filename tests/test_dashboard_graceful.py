"""Tests for the dashboard's graceful API-unavailable handling."""

from unittest.mock import patch

import pytest

from dashboard.app import _fetch_cached, _render_fetch


@pytest.fixture(autouse=True)
def clear_cache():
    """Clear Streamlit's cache_data between tests to avoid cross-test contamination."""
    from dashboard.app import st as dashboard_st
    dashboard_st.cache_data.clear()
    yield
    dashboard_st.cache_data.clear()


def test_fetch_cached_success():
    with patch("dashboard.app.fetch") as m:
        m.return_value = ([{"id": 1}], None)
        data, err = _fetch_cached("/events")
        assert err is None
        assert data == [{"id": 1}]


def test_fetch_cached_error():
    with patch("dashboard.app.fetch") as m:
        m.side_effect = Exception("connection refused")
        data, err = _fetch_cached("/events")
        assert data is None
        assert err is not None
        assert "connection refused" in err


def test_render_fetch_error_sets_api_unavailable():
    import dashboard.app as app_mod
    app_mod.st.session_state.clear()
    app_mod.st.session_state.api_available = None

    with patch("dashboard.app._fetch_cached") as m:
        m.return_value = (None, "connection refused")
        result = _render_fetch("/events", "events", "No events")
        assert result is None
        assert app_mod.st.session_state.api_available is False


def test_render_fetch_success_sets_api_available():
    import dashboard.app as app_mod
    app_mod.st.session_state.clear()
    app_mod.st.session_state.api_available = None

    with patch("dashboard.app._fetch_cached") as m:
        m.return_value = ([{"id": 1}], None)
        result = _render_fetch("/events", "events", "No events")
        assert result == [{"id": 1}]
        assert app_mod.st.session_state.api_available is True