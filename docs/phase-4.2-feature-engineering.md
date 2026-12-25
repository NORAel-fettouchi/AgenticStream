# Phase 4.2 — Feature Engineering

## Files
- `ml/features.py` — pure feature extraction functions
- `ml/feature_pipeline.py` — reads from HistoricalStore, computes, persists
- `tests/test_features.py` — 7 tests

## Features
USGS, GDACS, correlation, spatial context (see plan §4.3).

## Determinism
- `feature_id = entity_type:entity_id:feature_version`
- `FEATURE_VERSION = "1.0"`
- Upsert via `INSERT OR REPLACE`.

## Limits
- No ML model yet (Phase 4.3).
- Spatial context requires in-memory event list.
