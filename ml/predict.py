"""Inference entrypoint (Phase 4.4)."""
from __future__ import annotations
import argparse
import json
from pathlib import Path
from storage.sqlite_store import HistoricalStore
from ml.model import AnomalyModel

_PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DB = str(_PROJECT_ROOT / "storage" / "data" / "historical.db")
DEFAULT_MODEL = str(_PROJECT_ROOT / "ml" / "models" / "isolation_forest_v1.joblib")


def predict(db_path=DEFAULT_DB, model_path=DEFAULT_MODEL, kafka_producer=None):
    store = HistoricalStore(db_path)
    model = AnomalyModel.load(model_path)
    try:
        names, matrix = store.get_feature_matrix()
        if not matrix:
            return []
        rows = store.get_features()
        preds = model.predict(matrix)
        out = []
        for r, p in zip(rows, preds):
            fid = r["feature_id"]
            entity_type = r["entity_type"]
            entity_id = r["entity_id"]
            pid = f"prediction:{model.metadata.get('model_version','1.0')}:{entity_id}"
            store.insert_prediction(
                prediction_id=pid,
                model_version=model.metadata.get("model_version", "1.0"),
                entity_type=entity_type,
                entity_id=entity_id,
                anomaly_score=p["anomaly_score"],
                is_anomaly=p["is_anomaly"],
                threshold=0.0,
                feature_json=r["feature_json"],
            )
            out.append((pid, p))
            if kafka_producer is not None and p["is_anomaly"]:
                try:
                    kafka_producer.publish("events.detected", {"prediction_id": pid})
                except Exception:
                    pass
        return out
    finally:
        store.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=DEFAULT_DB)
    ap.add_argument("--model", default=DEFAULT_MODEL)
    args = ap.parse_args()
    print(len(predict(args.db, args.model)))
