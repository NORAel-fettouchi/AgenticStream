"""Base agent class."""
from __future__ import annotations
from typing import Any

class BaseAgent:
    name: str = "base"

    def handle(self, request: dict[str, Any]) -> dict[str, Any]:
        raise NotImplementedError

    def validate(self, request: dict[str, Any]) -> bool:
        return isinstance(request, dict) and "trace_id" in request and "action" in request
