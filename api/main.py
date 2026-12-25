import os
from fastapi import FastAPI, Query, HTTPException
from storage.sqlite_store import HistoricalStore

DB_PATH = os.environ.get("AGENTICSTREAM_DB", "storage/data/historical.db")

app = FastAPI(title="AgenticStream API")

def get_store():
    return HistoricalStore(DB_PATH)

@app.get("/health")
def health():
    try:
        s = get_store()
        s.close()
        return {"status": "ok"}
    except Exception as e:
        raise HTTPException(status_code=503, detail=str(e))

@app.get("/events")
def events(limit: int = Query(50, ge=1, le=1000), offset: int = Query(0, ge=0), source: str | None = None):
    s = get_store()
    try:
        rows = s._db.execute("SELECT * FROM raw_events").fetchall()
        if source:
            rows = [r for r in rows if r["source"] == source]
        return [dict(r) for r in rows[offset:offset+limit]]
    finally:
        s.close()

@app.get("/correlations")
def correlations(limit: int = Query(50, ge=1, le=1000), offset: int = Query(0, ge=0), status: str | None = None):
    s = get_store()
    try:
        rows = s._db.execute("SELECT * FROM correlations").fetchall()
        if status:
            rows = [r for r in rows if r["status"] == status]
        return [dict(r) for r in rows[offset:offset+limit]]
    finally:
        s.close()

@app.get("/predictions")
def predictions(limit: int = Query(50, ge=1, le=1000), offset: int = Query(0, ge=0)):
    s = get_store()
    try:
        rows = s.get_predictions()[offset:offset+limit]
        return rows
    finally:
        s.close()

@app.get("/investigations")
def investigations(limit: int = Query(50, ge=1, le=1000), offset: int = Query(0, ge=0)):
    s = get_store()
    try:
        rows = s.get_investigations()[offset:offset+limit]
        return rows
    finally:
        s.close()

@app.get("/decisions")
def decisions(limit: int = Query(50, ge=1, le=1000), offset: int = Query(0, ge=0)):
    s = get_store()
    try:
        rows = s.get_investigations()[offset:offset+limit]
        return [{"investigation_id": r["investigation_id"], "decision": r["decision"], "confidence": r["confidence"], "requires_human": bool(r["requires_human"])} for r in rows]
    finally:
        s.close()
