import os, requests

API_URL = os.environ.get("AGENTICSTREAM_API_URL", "http://localhost:8000")

def fetch(path):
    try:
        r = requests.get(f"{API_URL}{path}", timeout=5)
        r.raise_for_status()
        return r.json(), None
    except Exception as e:
        return None, str(e)
