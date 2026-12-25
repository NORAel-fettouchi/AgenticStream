import os, tempfile
import numpy as np
from storage.sqlite_store import HistoricalStore
from ml.feature_pipeline import compute_and_store
from ml.model import AnomalyModel
from ml.predict import predict

def test_predict_persist_dedup():
    fd, db = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    os.remove(db)
    store = HistoricalStore(db)
    for i in range(60):
        ev = {
            "event_id": f"e{i}",
            "source": "usgs",
            "event_type": "earthquake_observed",
            "event_time": "2024-01-01T00:00:00Z",
            "payload": {"magnitude": 4.0+i*0.01, "depth_km": 10.0, "latitude": 1.0, "longitude": 2.0, "magnitude_type": "mw"},
        }
        store.insert_raw_event(ev)
    store.close()
    s = HistoricalStore(db)
    compute_and_store(s)
    s.close()
    m = AnomalyModel.build()
    s2 = HistoricalStore(db)
    names, matrix = s2.get_feature_matrix()
    m.feature_names = names
    m.fit(matrix)
    mp = os.path.join(tempfile.gettempdir(), "m2.joblib")
    m.save(mp)
    s2.close()
    n = predict(db, mp)
    assert len(n) == 60
    s3 = HistoricalStore(db)
    preds = s3.get_predictions()
    assert len(preds) == 60
    predict(db, mp)
    preds2 = HistoricalStore(db).get_predictions()
    assert len(preds2) == 60
