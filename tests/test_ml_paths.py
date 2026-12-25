"""Tests for ML module path resolution relative to project root."""

from pathlib import Path

import ml.evaluate
import ml.predict
import ml.train

_PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_predict_default_paths_are_absolute():
    assert Path(ml.predict.DEFAULT_DB).is_absolute()
    assert Path(ml.predict.DEFAULT_MODEL).is_absolute()
    assert str(Path(ml.predict.DEFAULT_DB)) == str(_PROJECT_ROOT / "storage" / "data" / "historical.db")
    assert str(Path(ml.predict.DEFAULT_MODEL)) == str(
        _PROJECT_ROOT / "ml" / "models" / "isolation_forest_v1.joblib"
    )


def test_train_default_paths_are_absolute():
    assert Path(ml.train.DEFAULT_DB).is_absolute()
    assert Path(ml.train.DEFAULT_MODEL).is_absolute()
    assert str(Path(ml.train.DEFAULT_DB)) == str(_PROJECT_ROOT / "storage" / "data" / "historical.db")
    assert str(Path(ml.train.DEFAULT_MODEL)) == str(
        _PROJECT_ROOT / "ml" / "models" / "isolation_forest_v1.joblib"
    )


def test_evaluate_default_path_is_absolute():
    assert Path(ml.evaluate.DEFAULT_DB).is_absolute()
    assert str(Path(ml.evaluate.DEFAULT_DB)) == str(_PROJECT_ROOT / "storage" / "data" / "historical.db")