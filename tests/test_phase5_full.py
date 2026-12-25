import tempfile, os
from storage.sqlite_store import HistoricalStore
from agents.orchestrator import InvestigationOrchestrator
from agents.agents import InvestigatorAgent

def test_investigator_tools():
    a = InvestigatorAgent()
    r = a.handle({"trace_id": "t", "context": {"source": "usgs"}})
    assert "get_usgs_events" in r["data"]["tools"]

def test_orchestrator_persist():
    fd, db = tempfile.mkstemp(suffix=".db"); os.close(fd); os.remove(db)
    store = HistoricalStore(db)
    orch = InvestigationOrchestrator(store)
    res = orch.run({"source": "usgs"})
    assert res["critic"]["data"]["decision"] == "approved"
    invs = store.get_investigations()
    assert len(invs) == 1
    assert invs[0]["trace_id"] == res["trace_id"]
