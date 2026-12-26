import numpy as np
from ml.model import AnomalyModel, MIN_SAMPLES

def _data(n=60):
    rng = np.random.default_rng(0)
    X = rng.normal(size=(n, 4))
    return X.tolist()

def test_train_save_load_predict():
    X = _data()
    m = AnomalyModel.build()
    m.feature_names = ["a","b","c","d"]
    m.fit(X)
    assert m.metadata["n_samples"] == 60
    import tempfile, os
    p = os.path.join(tempfile.gettempdir(), "m.joblib")
    m.save(p)
    m2 = AnomalyModel.load(p)
    res = m2.predict(X[:5])
    assert len(res) == 5
    for r in res:
        assert 0.0 <= r["anomaly_score"] <= 1.0
        assert isinstance(r["is_anomaly"], bool)

def test_min_samples():
    X = _data(10)
    m = AnomalyModel.build()
    try:
        m.fit(X)
        assert False
    except ValueError:
        pass

def test_deterministic():
    X = _data()
    m1 = AnomalyModel.build(); m1.feature_names=["a","b","c","d"]; m1.fit(X)
    m2 = AnomalyModel.build(); m2.feature_names=["a","b","c","d"]; m2.fit(X)
    r1 = m1.predict(X[:3]); r2 = m2.predict(X[:3])
    assert [r["is_anomaly"] for r in r1] == [r["is_anomaly"] for r in r2]
