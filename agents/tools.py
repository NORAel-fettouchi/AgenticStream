"""Tools for agents (Phase 5.2)."""
from __future__ import annotations
from storage.sqlite_store import HistoricalStore

class AgentTools:
    def __init__(self, store: HistoricalStore):
        self.store = store

    def get_usgs_events(self):
        return [r for r in self.store._db.execute("SELECT * FROM raw_events WHERE source='usgs'").fetchall()]

    def get_gdacs_events(self):
        return [r for r in self.store._db.execute("SELECT * FROM raw_events WHERE source='gdacs'").fetchall()]

    def get_correlations(self):
        return self.store._db.execute("SELECT * FROM correlations").fetchall()

    def get_predictions(self):
        return self.store.get_predictions()

    def get_nearby_events(self, lat, lon, radius_km=50):
        return []

    def get_features(self):
        return self.store.get_features()
