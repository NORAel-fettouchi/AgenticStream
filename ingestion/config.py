"""Settings shared by the ingestion applications."""
import os
from pathlib import Path

RAW_TOPIC = "data.raw"
DEFAULT_OUTBOX_PATH = (
    Path(__file__).resolve().parents[1]
    / "storage"
    / "data"
    / "agenticstream-outbox.sqlite3"
)


def bootstrap_servers() -> str:
    """Kafka address, overridable with the KAFKA_BOOTSTRAP_SERVERS variable."""
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")


def outbox_database_path() -> Path:
    """Return the SQLite outbox path, overridable with AGENTICSTREAM_OUTBOX_PATH."""
    configured_path = os.getenv("AGENTICSTREAM_OUTBOX_PATH")
    if configured_path is None or not configured_path.strip():
        return DEFAULT_OUTBOX_PATH
    return Path(configured_path).expanduser()


def outbox_busy_timeout_ms() -> int:
    """Return SQLite's lock wait timeout in milliseconds."""
    raw_timeout = os.getenv("OUTBOX_BUSY_TIMEOUT_MS", "5000")
    try:
        timeout = int(raw_timeout)
    except ValueError as exc:
        raise ValueError("OUTBOX_BUSY_TIMEOUT_MS must be an integer") from exc
    if timeout < 0:
        raise ValueError("OUTBOX_BUSY_TIMEOUT_MS must be non-negative")
    return timeout
