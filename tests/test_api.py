import os, tempfile, importlib
from storage.sqlite_store import HistoricalStore

def _make_client():
    fd, db = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    os.remove(db)
    prev = os.environ.get("AGENTICSTREAM_DB")
    os.environ["AGENTICSTREAM_DB"] = db
    import api.main
    importlib.reload(api.main)
    from fastapi.testclient import TestClient
    client = TestClient(api.main.app)
    return client, db, prev

def _cleanup(db, prev):
    if prev is None:
        os.environ.pop("AGENTICSTREAM_DB", None)
    else:
        os.environ["AGENTICSTREAM_DB"] = prev
    try:
        os.remove(db)
    except OSError:
        pass

def test_health_and_endpoints():
    client, db, prev = _make_client()
    try:
        s = HistoricalStore(db)
        ev = {"event_id":"e1","source":"usgs","event_type":"earthquake_observed","event_time":"2024-01-01T00:00:00Z","payload":{"magnitude":4.0}}
        s.insert_raw_event(ev)
        s.close()
        assert client.get("/health").status_code == 200
        for ep in ["/events","/correlations","/predictions","/investigations","/decisions"]:
            assert client.get(ep).status_code == 200
        r = client.get("/events?source=usgs")
        assert r.status_code == 200 and len(r.json()) == 1
        r = client.get("/events?limit=1&offset=0")
        assert r.status_code == 200 and len(r.json()) == 1
    finally:
        _cleanup(db, prev)

def test_validation():
    client, db, prev = _make_client()
    try:
        assert client.get("/events?limit=0").status_code == 422
        assert client.get("/events?offset=-1").status_code == 422
    finally:
        _cleanup(db, prev)
