# Phase 6 — Implementation Plan

## 6.1 API Backend
FastAPI (lightweight) exposing events, correlations, predictions, investigations. Reuse HistoricalStore.

## 6.2 Dashboard temps réel
Streamlit dashboard reading SQLite + Kafka topics.

## 6.3 Monitoring
Prometheus + Grafana via docker-compose additions (optional). Loki for logs.

## 6.4 Resilience
Failure scenarios: Kafka down, SQLite lock, consumer restart. Tests.

## 6.5 Evaluation & final demo
End-to-end demo script, metrics, documentation.

Constraints: reuse existing, no heavy deps, limited resources. Tests: unit + Kafka E2E (missing, to implement). Acceptance: API works, dashboard displays, monitoring up, resilience verified, demo reproducible.
