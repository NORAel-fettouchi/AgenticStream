"""Common message schemas for Phase 5 agents."""
from __future__ import annotations
import uuid
from dataclasses import dataclass, asdict
from typing import Any

def new_trace_id() -> str:
    return str(uuid.uuid4())

@dataclass
class AgentRequest:
    trace_id: str
    agent: str
    action: str
    payload: dict[str, Any]

    def to_dict(self):
        return asdict(self)

@dataclass
class AgentResult:
    trace_id: str
    agent: str
    status: str
    data: dict[str, Any]

    def to_dict(self):
        return asdict(self)
