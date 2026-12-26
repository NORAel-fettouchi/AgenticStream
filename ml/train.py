"""Training entrypoint (Phase 4.3)."""
from __future__ import annotations
import argparse
from pathlib import Path
from storage.sqlite_store import HistoricalStore
from ml.model import AnomalyModel, MODEL_VERSION
from ml.feature_pipeline import compute_and_store

_PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DB = str(_PROJECT_ROOT / "storage" / "data" / "historical.db")
DEFAULT_MODEL = str(_PROJECT_ROOT / "ml" / "models" / "isolation_forest_v1.joblib")


def train(db_path=DEFAULT_DB, model_path=DEFAULT_MODEL, contamination=0.05):
    store = HistoricalStore(db_path)
    try:
        compute_and_store(store)
        names, matrix = store.get_feature_matrix()
        if len(matrix) < 50:
            raise RuntimeError(f"insufficient samples: {len(matrix)} < 50")
        model = AnomalyModel.build(contamination=contamination)
        model.feature_names = names
        model.fit(matrix)
        model.save(model_path)
        return model
    finally:
        store.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=DEFAULT_DB)
    ap.add_argument("--model", default=DEFAULT_MODEL)
    ap.add_argument("--contamination", type=float, default=0.05)
    args = ap.parse_args()
    m = train(args.db, args.model, args.contamination)
    print("trained", m.metadata["n_samples"])
