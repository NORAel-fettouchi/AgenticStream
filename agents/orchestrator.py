"""Orchestrator wiring agents (Phase 5.5)."""
from __future__ import annotations
import uuid
from agents.registry import AGENTS
from storage.sqlite_store import HistoricalStore

class InvestigationOrchestrator:
    def __init__(self, store: HistoricalStore):
        self.store = store

    def run(self, trigger: dict):
        trace_id = trigger.get("trace_id") or str(uuid.uuid4())
        inv_id = f"inv:{trace_id}"
        obs = AGENTS["observer"].handle({"trace_id": trace_id, "action": "observe"})
        inv = AGENTS["investigator"].handle({"trace_id": trace_id, "context": trigger, "data": {}})
        analytics_input = {"trace_id": trace_id, "data": {"confidence": 0.75, "explanation": "investigation done"}}
        ana = AGENTS["analytics"].handle(analytics_input)
        critic = AGENTS["critic"].handle({"trace_id": trace_id, "data": ana["data"]})
        self.store.insert_investigation(
            investigation_id=inv_id,
            trace_id=trace_id,
            trigger=trigger,
            tools=inv["data"].get("tools"),
            result={"observer": obs, "investigator": inv, "analytics": ana, "critic": critic},
            confidence=ana["data"].get("confidence"),
            decision=critic["data"].get("decision"),
            requires_human=critic["data"].get("requires_human", False),
        )
        return {"trace_id": trace_id, "investigation_id": inv_id, "critic": critic}
