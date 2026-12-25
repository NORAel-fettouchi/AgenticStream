# Phase 5.4 — Critic & Human Validation

CriticAgent marks requires_human=True when confidence < 0.6, decision becomes pending_human; otherwise approved. Traceable via investigations table. Tests: tests/test_phase5_agents.py.
