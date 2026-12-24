"""Settings shared by the ingestion applications."""
import os

RAW_TOPIC = "data.raw"


def bootstrap_servers() -> str:
    """Kafka address, overridable with the KAFKA_BOOTSTRAP_SERVERS variable."""
    return os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
