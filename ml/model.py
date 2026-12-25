"""ML model wrapper for AgenticStream (Phase 4.3)."""
from __future__ import annotations
import json
import math
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import joblib
import numpy as np
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler

MODEL_VERSION = "1.0"
MIN_SAMPLES = 50
RANDOM_STATE = 42


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


class AnomalyModel:
    def __init__(self, model=None, scaler=None, feature_names=None, metadata=None):
        self.model = model
        self.scaler = scaler
        self.feature_names = list(feature_names or [])
        self.metadata = metadata or {}

    @staticmethod
    def build(contamination=0.05, n_estimators=100):
        model = IsolationForest(
            n_estimators=n_estimators,
            contamination=contamination,
            max_samples="auto",
            random_state=RANDOM_STATE,
            n_jobs=1,
        )
        scaler = StandardScaler()
        return AnomalyModel(model=model, scaler=scaler)

    def fit(self, X):
        X = np.asarray(X, dtype=float)
        if X.ndim == 1:
            X = X.reshape(-1, 1)
        if X.shape[0] < MIN_SAMPLES:
            raise ValueError(f"need at least {MIN_SAMPLES} samples, got {X.shape[0]}")
        # impute NaN/inf
        col_medians = np.nanmedian(X, axis=0)
        col_medians = np.where(np.isnan(col_medians), 0.0, col_medians)
        inds = np.where(np.isnan(X) | np.isinf(X))
        X = X.copy()
        X[inds] = np.take(col_medians, inds[1])
        self.scaler.fit(X)
        Xs = self.scaler.transform(X)
        self.model.fit(Xs)
        self.metadata = {
            "model_version": MODEL_VERSION,
            "trained_at": _utc_now(),
            "n_samples": int(X.shape[0]),
            "n_features": int(X.shape[1]),
            "feature_names": self.feature_names,
            "params": self.model.get_params(),
            "random_state": RANDOM_STATE,
        }
        return self

    def predict(self, X):
        X = self._prepare(X)
        Xs = self.scaler.transform(X)
        labels = self.model.predict(Xs)
        decision = self.model.decision_function(Xs)
        scores = self.model.score_samples(Xs)
        # normalize score_samples to [0,1] where 1=anomaly (monotonic rescale)
        # use sigmoid-ish: lower score_samples -> higher anomaly. Use min-max over batch.
        norm = self._normalize(scores)
        result = []
        for i in range(len(X)):
            result.append({
                "is_anomaly": bool(labels[i] == -1),
                "anomaly_score": float(norm[i]),
                "decision_function": float(decision[i]),
                "score_samples": float(scores[i]),
            })
        return result

    def _prepare(self, X):
        X = np.asarray(X, dtype=float)
        if X.ndim == 1:
            X = X.reshape(1, -1)
        col_medians = np.nanmedian(X, axis=0) if X.shape[0] > 0 else np.zeros(X.shape[1])
        col_medians = np.where(np.isnan(col_medians), 0.0, col_medians)
        inds = np.where(np.isnan(X) | np.isinf(X))
        X = X.copy()
        X[inds] = np.take(col_medians, inds[1])
        return X

    def _normalize(self, scores):
        scores = np.asarray(scores, dtype=float)
        # anomaly score: lower score_samples -> more anomalous -> higher score
        inv = -scores
        mn, mx = float(inv.min()), float(inv.max())
        if mx - mn < 1e-12:
            return np.zeros_like(inv)
        return (inv - mn) / (mx - mn)

    def save(self, path):
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        joblib.dump({"model": self.model, "scaler": self.scaler, "feature_names": self.feature_names, "metadata": self.metadata}, path)
        meta_path = path.with_suffix(".json") if False else path.parent / "model_metadata.json"
        meta_path.write_text(json.dumps(self.metadata, indent=2, default=str), encoding="utf-8")

    @classmethod
    def load(cls, path):
        obj = joblib.load(path)
        m = cls(model=obj["model"], scaler=obj["scaler"], feature_names=obj.get("feature_names"), metadata=obj.get("metadata", {}))
        return m
