# Phase 5.2 — Tools & Memory

Tools in agents/tools.py (AgentTools) access SQLite raw events, correlations, predictions, features. Memory: investigations table in storage/sqlite_store.py (insert_investigation/get_investigations). Idempotent via INSERT OR REPLACE. Tests: tests/test_phase5_full.py.
