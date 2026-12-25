# Phase 4 — Historical Storage, Feature Engineering & Machine Learning

## 1. Phase objective

Prepare the design and implementation plan for the next major capability of
AgenticStream: persisting historical events and correlation results, building
derived features, and running a real anomaly detection model that produces
predictions consumed by the downstream multi-agent system.

This document is a **plan only**. No code files are modified by this phase
preparation. No Kafka data, topics, or volumes are touched.

## 2. Current architecture summary (Phases 1–3)

### Data flow (verified)

```
USGS API ─────┐
              │
GDACS RSS ─────┤──► Unified Python ingestion
              │         │
Open-Meteo ───┘         ▼
                 SQLite Outbox (at-least-once)
                        │
                        ▼
                 KafkaEventPublisher
                        │
                        ▼
                  Kafka KRaft 4.3.1
                  topic: data.raw
                        │
            ┌───────────┴─────────────────┐
            ▼                             ▼
   Phase 3.6 job (USGS windows)    Phase 3.8 job (correlation)
   - watermarks, tumbling windows  - KeyedCoProcessFunction
   - geographic aggregation       - ListState + ValueState (TTL)
   - late-event side output       - correlate_pair() (Phase 3.7)
            │                             │
            ▼                             ▼
   logs: USGS_WINDOW_COUNT        Kafka data.features
   (no Kafka sink)                (correlation results, key=correlation_id)
```

### Verified components

| Component | Location | Status |
|---|---|---|
| Ingestion connectors | `ingestion/connectors/{usgs,open_meteo,gdacs}.py` | Implemented, tested |
| Common event schema | `ingestion/schemas/event.py` | Implemented |
| SQLite Outbox | `ingestion/outbox/{store,dispatcher}.py` | Implemented, at-least-once |
| Kafka publisher | `ingestion/producers/sample_producer.py` | Implemented |
| Flink JSON parser | `streaming/event_parser.py` | Implemented, tested |
| Event time normalization | `streaming/event_time.py` | Implemented, tested |
| USGS windows/watermarks | `streaming/usgs_event_windows.py`, `streaming/flink_window_functions.py` | Implemented, tested |
| Flink USGS job | `streaming/jobs/kafka_source_smoke.py` | Implemented, Docker-verified |
| Correlation engine | `streaming/correlation/*.py` | Implemented, 83 tests |
| Flink correlation job | `streaming/jobs/kafka_correlation.py` | Implemented, unit-tested, PyFlink API verified |
| Kafka topics | `kafka/config/topics.conf` | 7 topics, 3 partitions, RF 1 |
| Tests | `tests/` | 381 passing |

### Topics and their current usage

| Topic | Status | Phase 4 role |
|---|---|---|
| `data.raw` | Active (ingestion) | Source for historical persistence and feature derivation |
| `data.cleaned` | Unused (defined) | Candidate for validated/cleaned events persistence |
| `data.features` | Active (correlation results) | Source for ML feature extraction and prediction input |
| `events.detected` | Unused (defined) | Candidate for anomaly detection outputs |
| `agents.requests` | Unused (defined) | Downstream consumer of ML predictions |
| `agents.results` | Unused (defined) | Downstream consumer of investigation results |
| `decisions` | Unused (defined) | Downstream consumer of final decisions |

### Event schemas (verified from connectors)

**USGS** (`source=usgs`, `event_type=earthquake_observed`):
- `event_id`, `event_time` (origin time, UTC)
- `payload.latitude`, `payload.longitude`, `payload.magnitude`
- `payload.depth_km`, `payload.magnitude_type`, `payload.place`
- `payload.native_id`, `payload.logical_event_id`
- `payload.source_updated_at`, `payload.retrieved_at`

**GDACS** (`source=gdacs`, `event_type=disaster_notification`):
- `event_id`, `event_time` (notification time, UTC)
- `payload.hazard_type_code`, `payload.gdacs_event_id`, `payload.gdacs_episode_id`
- `payload.active_from`, `payload.active_to` (validity interval)
- `payload.latitude`, `payload.longitude`, `payload.bbox`
- `payload.alert_level`, `payload.is_current`, `payload.published_at`

**Open-Meteo** (`source=open_meteo`, `event_type=weather_forecast`):
- `event_id`, `event_time` (forecast valid time, UTC, may be future)
- `payload.latitude`, `payload.longitude`, `payload.valid_time`
- `payload.values` (temperature_2m, relative_humidity_2m, precipitation, wind_speed_10m, weather_code)
- `payload.units`, `payload.location_id`, `payload.location_name`

**Correlation result** (in `data.features`):
- `correlation_id`, `correlation_type`, `usgs_event_id`, `gdacs_event_id`
- `status` (confirmed/potential/rejected), `confidence_score`, `confidence_level`
- `distance_km`, `temporal_match`, `geographic_match`
- `temporal_difference_seconds`, `evidence`, `rejection_reasons`, `correlated_at`

## 3. Reusable components for Phase 4

| Component | Reusable for |
|---|---|
| `ingestion/schemas/event.py` | Common envelope validation for persisted records |
| `streaming/event_parser.py` | Parsing events from Kafka for storage consumer |
| `streaming/event_time.py` | UTC normalization for historical timestamps |
| `streaming/correlation/engine.py` | `correlate_pair()` for feature derivation |
| `streaming/correlation/geometry.py` | Haversine distance for spatial features |
| `streaming/correlation/temporal.py` | Interval validation for temporal features |
| `streaming/correlation/config.py` | Configuration pattern (env vars + validation) |
| `streaming/correlation/flink_integration.py` | Job settings pattern, wrapper parsing |
| `ingestion/outbox/store.py` | SQLite persistence pattern (WAL, schema, constraints) |
| `ingestion/http/` | HTTP client with retries (if external ML model needed) |

## 4. Recommended architecture

### 4.1 Storage choice: SQLite (reuse existing)

**Recommendation: SQLite as the historical store.** Justification:

- Already used for the transactional Outbox (WAL mode, proven).
- No new infrastructure: no PostgreSQL, no MinIO, no external database.
- Lightweight: runs in-process, no separate container or network.
- Supports indexed queries, transactions, and concurrent reads.
- Sufficient for university project volumes (thousands of events, not billions).
- Python built-in `sqlite3` module — no new dependency.

**What to store:**
1. `raw_events` — every event received from `data.raw` (append-only, deduplicated by `event_id`).
2. `correlations` — every correlation result from `data.features` (deduplicated by `correlation_id`).
3. `features` — derived feature vectors ready for ML (one row per event or correlation).
4. `predictions` — ML model outputs (anomaly score, label, timestamp).

**What NOT to store:**
- Full Kafka topic replay (Kafka already retains 72h).
- Raw API responses (connectors already normalize).

### 4.2 Historical storage schema (SQLite)

```sql
-- Raw events (append-only, deduplicated)
CREATE TABLE raw_events (
    event_id         TEXT PRIMARY KEY,
    source           TEXT NOT NULL,
    event_type       TEXT NOT NULL,
    event_time       TEXT NOT NULL,        -- UTC ISO 8601
    event_time_ms    INTEGER NOT NULL,     -- epoch millis for indexing
    payload_json     TEXT NOT NULL,        -- full payload as JSON
    ingested_at      TEXT NOT NULL,        -- UTC ISO 8601
    kafka_partition  INTEGER,
    kafka_offset     INTEGER
);

-- Correlation results (append-only, deduplicated)
CREATE TABLE correlations (
    correlation_id   TEXT PRIMARY KEY,
    correlation_type TEXT NOT NULL,
    usgs_event_id    TEXT NOT NULL,
    gdacs_event_id   TEXT NOT NULL,
    status           TEXT NOT NULL,       -- confirmed/potential/rejected
    confidence_score REAL,
    distance_km      REAL,
    temporal_match   INTEGER NOT NULL,    -- 0/1
    geographic_match INTEGER NOT NULL,    -- 0/1
    correlated_at    TEXT NOT NULL,
    result_json      TEXT NOT NULL         -- full CorrelationResult JSON
);

-- Derived features (one row per feature set)
CREATE TABLE features (
    feature_id       TEXT PRIMARY KEY,    -- deterministic: source + event_id + feature_version
    entity_type      TEXT NOT NULL,       -- 'usgs_event', 'gdacs_event', 'correlation'
    entity_id        TEXT NOT NULL,       -- event_id or correlation_id
    feature_version  TEXT NOT NULL,       -- schema version for reproducibility
    feature_json     TEXT NOT NULL,       -- feature vector as JSON
    computed_at      TEXT NOT NULL
);

-- ML predictions (one row per prediction)
CREATE TABLE predictions (
    prediction_id    TEXT PRIMARY KEY,   -- deterministic: model_version + entity_id
    model_version    TEXT NOT NULL,
    entity_type      TEXT NOT NULL,
    entity_id        TEXT NOT NULL,
    anomaly_score    REAL NOT NULL,      -- [0, 1] or raw score
    is_anomaly       INTEGER NOT NULL,   -- 0/1
    threshold        REAL,
    predicted_at     TEXT NOT NULL,
    feature_json     TEXT                 -- features used (for audit)
);
```

Indexes on `source`, `event_type`, `event_time_ms`, `status`, `entity_type`.

### 4.2.1 Kafka consumer idempotence and crash recovery

**Deduplication strategy (at-least-once Kafka to SQLite):**

The Kafka consumer uses **at-least-once** delivery semantics (consistent with
Phase 2 Outbox). The SQLite store must therefore be idempotent: reprocessing
the same Kafka message must not create duplicate rows.

- 
aw_events.event_id is the **PRIMARY KEY**. The consumer uses
  INSERT OR IGNORE (or INSERT ... ON CONFLICT(event_id) DO NOTHING) so
  that a duplicate event_id is silently skipped. The row is never updated
  after first insertion (append-only, immutable).
- correlations.correlation_id is the **PRIMARY KEY** with the same
  INSERT OR IGNORE strategy. A duplicate correlation result is skipped.
- eatures.feature_id is the **PRIMARY KEY** (deterministic:
  source + event_id + feature_version). Recomputing features for the same
  entity overwrites via INSERT OR REPLACE (upsert) because feature
  extraction may be re-run after a bug fix. The eature_version field
  tracks which extraction logic produced the row, enabling auditability.
- predictions.prediction_id is the **PRIMARY KEY** (deterministic:
  model_version + entity_id). Reprocessing with the same model version
  overwrites via INSERT OR REPLACE (upsert), since predictions are
  derived and not source-of-truth.

**Consumer offset management:**

- The consumer commits Kafka offsets **after** the SQLite transaction is
  committed (not before). This guarantees that a crash before commit leaves
  the offset uncommitted, so the message is re-delivered and processed again
  (idempotently).
- If the consumer crashes after SQLite commit but before offset commit, the
  message is re-delivered. The INSERT OR IGNORE / INSERT OR REPLACE
  strategy ensures no duplicate or corrupted state.
- Offset commit is manual (enable.auto.commit = false) to maintain full
  control over the commit-after-persist ordering.
- The consumer stores the Kafka partition and offset in 
aw_events for
  auditability and replay capability.

**Crash recovery sequence:**

1. Consumer crashes at any point.
2. On restart, the consumer reads the last committed offset from Kafka.
3. Messages after the last committed offset are re-delivered (at-least-once).
4. Each re-delivered message is processed idempotently by the SQLite store.
5. No data is lost (Kafka retains 72h; SQLite persists to disk).
6. No duplicate rows are created (PRIMARY KEY constraints + INSERT OR IGNORE).

**Guarantee:** at-least-once delivery with idempotent persistence. This is
NOT exactly-once, because a crash between SQLite commit and Kafka offset
commit results in reprocessing (which is harmless due to idempotence).

### 4.3 Feature engineering

Features are derived deterministically from raw events and correlations.
No LLM. Each feature is a numeric or boolean value with documented semantics.

#### USGS event features

| Feature | Source field | Description |
|---|---|---|
| `usgs_magnitude` | `payload.magnitude` | Earthquake magnitude (null → 0 or sentinel) |
| `usgs_depth_km` | `payload.depth_km` | Depth in km (null → -1 sentinel) |
| `usgs_latitude` | `payload.latitude` | WGS84 latitude |
| `usgs_longitude` | `payload.longitude` | WGS84 longitude |
| `usgs_event_hour` | `event_time` | Hour of day (0–23, UTC) |
| `usgs_event_dayofweek` | `event_time` | Day of week (0–6) |
| `usgs_magnitude_type` | `payload.magnitude_type` | Encoded as integer (ml=0, mb=1, mw=2, other=-1) |

#### GDACS event features

| Feature | Source field | Description |
|---|---|---|
| `gdacs_hazard_code` | `payload.hazard_type_code` | Encoded as integer (EQ=0, DR=1, TC=2, FL=3, other=-1) |
| `gdacs_alert_level` | `payload.alert_level` | Encoded: Green=0, Orange=1, Red=2, unknown=-1 |
| `gdacs_has_active_interval` | `active_from`/`active_to` | 1 if both present and valid |
| `gdacs_active_duration_hours` | `active_from`/`active_to` | Duration in hours (0 if invalid) |
| `gdacs_is_current` | `payload.is_current` | 1 if true, 0 otherwise |
| `gdacs_latitude` | `payload.latitude` | WGS84 latitude |
| `gdacs_longitude` | `payload.longitude` | WGS84 longitude |

#### Correlation features

| Feature | Source | Description |
|---|---|---|
| `corr_confidence_score` | `correlation.confidence_score` | [0, 1] |
| `corr_distance_km` | `correlation.distance_km` | Great-circle distance (or sentinel if null) |
| `corr_temporal_match` | `correlation.temporal_match` | 0/1 |
| `corr_geographic_match` | `correlation.geographic_match` | 0/1 |
| `corr_status` | `correlation.status` | Encoded: confirmed=2, potential=1, rejected=0 |
| `corr_temporal_difference_s` | `correlation.temporal_difference_seconds` | Signed seconds |

#### Spatial context features

| Feature | Description |
|---|---|
| `nearby_usgs_count_50km` | Number of USGS events within 50 km of this event in a 24h window |
| `nearby_gdacs_count_50km` | Number of GDACS events within 50 km in a 24h window |
| `max_nearby_magnitude` | Maximum magnitude of nearby USGS events |

### 4.4 ML model: IsolationForest

**Algorithm: IsolationForest** (scikit-learn).

Justification:
- Unsupervised anomaly detection: no labeled anomaly data required.
- Handles high-dimensional tabular data well.
- Fast training and inference on small datasets.
- Lightweight: scikit-learn is a standard, well-maintained library.
- Interpretable: produces anomaly scores and binary labels.
- No GPU required.

**Model configuration (initial):**
```python
from sklearn.ensemble import IsolationForest

model = IsolationForest(
    n_estimators=100,
    contamination=0.05,     # expected anomaly fraction (tunable)
    max_samples="auto",
    random_state=42,        # deterministic
    n_jobs=1,               # single thread (resource constraint)
)
```

**Training procedure:**
1. Collect feature vectors from the `features` table (minimum N samples, e.g., 50).
2. Impute missing values (median for numeric, 0 for boolean).
3. Standardize features (StandardScaler, saved alongside model).
4. Train IsolationForest.
5. Save model + scaler as a single artifact (joblib) with version tag.

**Inference:**
1. Load model + scaler from disk.
2. Transform new feature vector (impute + standardize).
3. Predict: `model.predict(X)` → 1 (normal) or -1 (anomaly).
4. Score: `model.score_samples(X)` → anomaly score (lower = more anomalous).
5. Normalize score to [0, 1] (0 = normal, 1 = anomaly) for downstream agents.
6. Write prediction to `predictions` table and optionally to `events.detected` topic.

**IsolationForest output definition and interpretation:**

Scikit-learn IsolationForest exposes three related outputs. Their semantics
must be understood precisely; they are NOT interchangeable and none of them
is a probability.

- `model.predict(X)` returns an array of `1` (normal) or `-1` (anomaly).
  This is the **binary classification decision** based on the model's internal
  threshold (derived from the `contamination` parameter). It is a hard
  label, not a confidence measure.
- `model.decision_function(X)` returns the **signed distance to the
  separating hyperplane**. Positive values indicate normal points, negative
  values indicate anomalies. The magnitude reflects how far the point is
  from the decision boundary. A value of zero is the decision boundary itself.
- `model.score_samples(X)` returns the **opposite of the anomaly score** (i.e.,
  the average path length in the isolation trees, negated and scaled). **Lower
  values indicate more anomalous samples.** This is NOT a probability and
  must NOT be interpreted as one. It is an unbounded score whose range depends
  on the training data and the number of trees.

**Threshold semantics:**

- The default threshold is `0` on `decision_function`: points with
  `decision_function < 0` are classified as anomalies (`predict = -1`).
- The `contamination` parameter (default 0.05) controls the expected fraction
  of anomalies in the training set and sets the offset that maps `score_samples`
  to `decision_function`. It does NOT represent a probability threshold for
  inference.
- For downstream consumption, the anomaly score is normalized to [0, 1] where
  `0 = normal` and `1 = anomaly`. This normalization is a **monotonic
  rescaling** of `score_samples` (e.g., min-max or sigmoid), NOT a probability
  calibration. It must be documented as a score, never as a probability.

**Rules for the implementation:**

1. Never store or display the score as a probability. The `predictions` table
   column `anomaly_score` holds the normalized score in [0, 1], and the
   field name in the API/dashboard must be `anomaly_score`, not `probability`.
2. `is_anomaly` is derived from `predict()` (or equivalently from
   `decision_function < 0`), not from the normalized score crossing an
   arbitrary threshold.
3. The `threshold` column in `predictions` stores the decision boundary value
   used (e.g., 0.0 for `decision_function`), not a probability threshold.
4. `decision_function` and `score_samples` are both persisted in the audit
   payload (`feature_json` or a dedicated field) for traceability, but only
   the normalized score and binary label are used for downstream decisions.

**Evaluation (without ground truth):**
- Silhouette score on anomaly/normal clusters (unsupervised metric).
- Distribution of anomaly scores (histogram, mean, std).
- Number of anomalies detected at various thresholds.
- Manual review of top-N anomalies by a human (university project).

**Model versioning:**
- Artifact filename: `ml/models/isolation_forest_v{version}.joblib`
- Version stored in `predictions.model_version`.
- Metadata file: `ml/models/model_metadata.json` (version, training date, feature list, hyperparameters, sample count).

### 4.5 Data flow (Phase 4)

```
Kafka data.raw ──► Storage consumer ──► SQLite raw_events
                                              │
Kafka data.features ──► Storage consumer ──► SQLite correlations
                                              │
                                              ▼
                                    Feature engineering
                                    (Python module)
                                              │
                                              ▼
                                    SQLite features
                                              │
                                              ▼
                                    ML training (offline)
                                    ml/train.py
                                              │
                                              ▼
                                    ml/models/isolation_forest_v1.joblib
                                              │
                                              ▼
                                    ML inference (online or batch)
                                    ml/predict.py
                                              │
                                              ▼
                                    SQLite predictions
                                              │
                                              ▼
                                    Kafka events.detected
                                              │
                                              ▼
                                    Multi-agent system (Phase 5)
```

## 5. Sub-phases (testable increments)

### Sub-phase 4.1 — Historical storage (SQLite)

**Deliverables:**
- `storage/sqlite_store.py` — SQLite schema, insert, query, dedup by PK.
- `storage/consumer.py` — Kafka consumer that persists `data.raw` and `data.features` to SQLite.
- `tests/test_storage_sqlite.py` — unit tests (in-memory SQLite, no Docker).

**Tests:**
- Insert and retrieve raw event.
- Dedup by `event_id` (upsert or skip).
- Insert correlation, retrieve by `correlation_id`.
- Query events by source, time range.
- Query correlations by status.

### Sub-phase 4.2 — Feature engineering

**Deliverables:**
- `ml/features.py` — feature extraction functions (pure Python, testable).
- `ml/feature_pipeline.py` — reads from SQLite, computes features, writes to `features` table.
- `tests/test_features.py` — unit tests for each feature function.

**Tests:**
- USGS feature extraction (magnitude, depth, hour, dayofweek).
- GDACS feature extraction (hazard code, alert level, active duration).
- Correlation feature extraction.
- Spatial context features (nearby counts).
- Missing value handling (imputation sentinels).
- Deterministic feature IDs.

### Sub-phase 4.3 — ML model training

**Deliverables:**
- `ml/train.py` — loads features from SQLite, trains IsolationForest, saves artifact.
- `ml/model.py` — model wrapper (load, predict, score, save, metadata).
- `tests/test_ml_model.py` — unit tests (synthetic data, no real model needed).

**Tests:**
- Model trains on synthetic feature matrix.
- Model saves and loads correctly.
- Prediction returns valid labels (-1, 1) and scores.
- Score normalization to [0, 1].
- Metadata file created with correct fields.
- Deterministic with fixed random_state.

### Sub-phase 4.4 — ML inference and evaluation

**Deliverables:**
- `ml/predict.py` — reads features from SQLite, runs inference, writes predictions.
- `ml/evaluate.py` — unsupervised evaluation metrics (silhouette, score distribution).
- `tests/test_ml_predict.py` — unit tests.

**Tests:**
- Inference on single feature vector.
- Inference on batch.
- Prediction written to `predictions` table.
- Evaluation metrics computed without error.
- No crash on empty feature set.

### Sub-phase 4.5 — Integration and documentation

**Deliverables:**
- Kafka consumer that publishes anomaly predictions to `events.detected`.
- Documentation: `docs/phase-4-historical-storage-ml.md`.
- End-to-end test plan (manual, with Docker).

## 6. Interfaces between components

### Kafka → Storage

A lightweight Python consumer (running on Windows host, not in Docker) reads
from `data.raw` and `data.features` and writes to SQLite. Pattern follows
`ingestion/consumers/raw_consumer.py`.

```python
# Pseudocode
consumer.subscribe(["data.raw", "data.features"])
for msg in consumer:
    event = parse_event(msg.value())
    if msg.topic() == "data.raw":
        store.insert_raw_event(event, partition, offset)
    elif msg.topic() == "data.features":
        store.insert_correlation(json.loads(msg.value()))
```

### Storage → Features

```python
# Pseudocode
features = feature_pipeline.compute_all(store)
store.insert_features(features)
```

### Features → ML

```python
# Pseudocode
X = store.get_feature_matrix(feature_version="1.0")
model = train(X, config)
model.save("ml/models/isolation_forest_v1.joblib")
```

### ML → Predictions → Kafka

```python
# Pseudocode
predictions = model.predict_batch(X)
store.insert_predictions(predictions)
producer.publish("events.detected", prediction_event)
```

### Prediction event schema (for `events.detected`)

```json
{
    "event_id": "prediction:<model_version>:<entity_id>",
    "source": "agenticstream_ml",
    "event_type": "anomaly_detected",
    "event_time": "<UTC ISO 8601>",
    "payload": {
        "model_version": "1.0",
        "entity_type": "usgs_event",
        "entity_id": "<event_id>",
        "anomaly_score": 0.85,
        "is_anomaly": true,
        "threshold": 0.7,
        "features_used": { ... }
    }
}
```

## 7. Dependencies

### New Python packages needed

| Package | Purpose | Size impact |
|---|---|---|
| `scikit-learn` | IsolationForest model | ~50 MB (with numpy) |
| `numpy` | Array operations (dependency of scikit-learn) | ~30 MB |
| `joblib` | Model serialization (included with scikit-learn) | 0 MB |

### Not needed (deliberately excluded)

| Technology | Reason |
|---|---|
| PostgreSQL | SQLite suffices; no new container, no new dependency |
| Parquet / pyarrow | Heavy dependency; SQLite JSON columns are sufficient for this volume |
| Kafka Connect | Overkill for SQLite sink; simple Python consumer is enough |
| Spark / Hadoop | Explicitly forbidden by project constraints |
| TensorFlow / PyTorch | Too heavy; scikit-learn IsolationForest is sufficient |
| MLflow | Overkill for university project; simple joblib + metadata JSON |
| Vector database | Not needed for this phase |

### requirements.txt update (future, not now)

```
scikit-learn>=1.4,<2.0
numpy>=1.24,<2.0
```

These will be added to `requirements.txt` when Phase 4 is implemented. For now,
the plan documents them.

## 8. Resource constraints

- **RAM:** 8 GB total. Kafka (1 GB), Flink (optional, ~1 GB). ML training
  on ~1000 samples with 10 features uses < 200 MB. Inference is negligible.
- **Disk:** SQLite database expected < 50 MB for 100k events. Model artifact
  < 5 MB.
- **CPU:** IsolationForest training on small data completes in < 5 seconds
  on a single thread (`n_jobs=1`).
- **No GPU needed.**

## 9. Implementation order

```
4.1 Historical storage (SQLite)
    └─► 4.2 Feature engineering
            └─► 4.3 ML training
                    └─► 4.4 ML inference + evaluation
                            └─► 4.5 Integration + documentation
```

Each sub-phase produces testable artifacts independently. No sub-phase depends
on Docker or Kafka being running (SQLite + pure Python).

## 10. Test strategy

| Sub-phase | Test file | What is tested |
|---|---|---|
| 4.1 | `tests/test_storage_sqlite.py` | Insert, dedup, query by source/time/status |
| 4.2 | `tests/test_features.py` | Each feature function, missing values, determinism |
| 4.3 | `tests/test_ml_model.py` | Train, save, load, predict, score normalization |
| 4.4 | `tests/test_ml_predict.py` | Single/batch inference, prediction persistence, evaluation |
| 4.5 | `tests/test_phase4_integration.py` | End-to-end: event → feature → prediction |

All tests run without Docker or Kafka. Synthetic data is used for ML tests.

## 11. Known limitations and risks

1. **No ground-truth labels.** Anomaly detection is unsupervised. Evaluation
   relies on unsupervised metrics and manual review. Precision/recall cannot be
   computed without labeled data.
2. **Cold start.** ML model requires a minimum number of samples (e.g., 50)
   before training. Until then, no predictions are produced.
3. **Feature drift.** Source data may change over time. Model retraining
   schedule is not automated in this phase.
4. **SQLite concurrency.** Single-writer limitation. The storage consumer and
   feature pipeline must not write concurrently without locking.
5. **No real-time streaming ML.** Inference is batch (on-demand or periodic),
   not per-event in Flink. Real-time scoring is a future enhancement.
6. **Correlation results are the richest features.** If few correlations exist
   (e.g., no GDACS alerts), ML features are sparse.

## 12. What is deliberately not implemented in this phase

- No PostgreSQL, Parquet, or vector database.
- No real-time streaming ML inference in Flink.
- No automated model retraining pipeline.
- No API or dashboard (Phase 6).
- No multi-agent system (Phase 5).
- No monitoring (Phase 7).
- No resilience testing (Phase 8).

## 13. Next recommended phase

After Phase 4:
- **Phase 5 — Multi-Agent System:** Use ML predictions and correlation results
  as inputs to at least four collaborating agents (Observer, Investigator,
  Analytics, Critic, Decision) communicating via `agents.requests` /
  `agents.results`.
- **Phase 6 — API and Dashboard:** Expose predictions, correlations, and
  events through a REST API and Streamlit dashboard.
- **Phase 7 — Monitoring:** Prometheus/Grafana/Loki for pipeline health.
- **Phase 8 — Resilience and Evaluation:** Controlled failure scenarios and
  performance measurement.
