"""Unsupervised evaluation (Phase 4.4)."""
from __future__ import annotations
import json
import statistics
from storage.sqlite_store import HistoricalStore


def evaluate(db_path="storage/data/historical.db"):
    store = HistoricalStore(db_path)
    try:
        preds = store.get_predictions()
        scores = [p["anomaly_score"] for p in preds]
        n = len(preds)
        anomalies = sum(1 for p in preds if p["is_anomaly"])
        return {
            "n_predictions": n,
            "n_anomalies": anomalies,
            "anomaly_rate": (anomalies / n) if n else 0.0,
            "score_mean": statistics.fmean(scores) if scores else 0.0,
            "score_min": min(scores) if scores else 0.0,
            "score_max": max(scores) if scores else 0.0,
        }
    finally:
        store.close()
