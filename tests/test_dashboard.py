from unittest.mock import patch
from dashboard.data import fetch

def test_fetch_success():
    with patch("dashboard.data.requests.get") as m:
        m.return_value.status_code = 200
        m.return_value.json.return_value = [{"id": 1}]
        data, err = fetch("/events")
        assert err is None
        assert data == [{"id": 1}]

def test_fetch_error():
    with patch("dashboard.data.requests.get") as m:
        m.side_effect = Exception("boom")
        data, err = fetch("/events")
        assert data is None
        assert "boom" in err
