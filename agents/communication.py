"""Lightweight Kafka communication helper."""
from __future__ import annotations
import json
from typing import Any

class AgentCommunicator:
    def __init__(self, producer=None, consumer=None):
        self.producer = producer
        self.consumer = consumer

    def send_request(self, topic: str, msg: dict[str, Any]):
        if self.producer is None:
            return False
        try:
            self.producer.produce(topic, value=json.dumps(msg).encode())
            self.producer.flush()
            return True
        except Exception:
            return False

    def send_result(self, topic: str, msg: dict[str, Any]):
        return self.send_request(topic, msg)
