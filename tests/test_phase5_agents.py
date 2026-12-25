from agents.messages import new_trace_id, AgentRequest, AgentResult
from agents.registry import AGENTS

def test_agents_exist():
    assert set(AGENTS.keys()) == {"observer","investigator","analytics","critic"}

def test_trace_id():
    tid = new_trace_id()
    assert isinstance(tid, str) and len(tid) > 0

def test_handle_flow():
    tid = new_trace_id()
    r = AGENTS["observer"].handle({"trace_id": tid, "action": "observe"})
    assert r["trace_id"] == tid
    r2 = AGENTS["analytics"].handle({"trace_id": tid, "data": {"confidence": 0.4}})
    assert r2["data"]["confidence"] == 0.4
    r3 = AGENTS["critic"].handle({"trace_id": tid, "data": {"confidence": 0.4}})
    assert r3["data"]["requires_human"] is True

def test_validation():
    from agents.base import BaseAgent
    a = BaseAgent()
    assert a.validate({"trace_id": "x", "action": "y"}) is True
    assert a.validate({}) is False
