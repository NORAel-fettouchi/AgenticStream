# Phase 3.7 — Cross-Source Event Correlation

## 1. Phase objective

Implement a real, deterministic, explainable cross-source event correlation
capability for AgenticStream. The purpose is to identify potentially related
disaster events using information from multiple independent sources.

This is **not** a simple concatenation of Kafka messages. A correlation must be
supported by explicit evidence:

1. Semantic compatibility between hazard types.
2. Geographic compatibility.
3. Temporal compatibility.
4. Validity and completeness of source data.

Unrelated events must be rejected. The engine is deterministic and testable
without requiring an LLM, Docker, or Kafka.

## 2. Architecture and data flow

The correlation engine lives in `streaming/correlation/` as a collection of
pure-Python modules. It is independent of the Flink runtime so its core logic
can be unit tested locally.

```
USGS event (data.raw) ─────────┐
                               ├──> Correlator ──> CorrelationResult
GDACS event (data.raw) ────────┘
```

Data flow:

1. Existing ingestion connectors (USGS, GDACS, Open-Meteo) publish normalized
   events to Kafka `data.raw` (Phase 2, preserved).
2. The existing Flink job (`streaming/jobs/kafka_source_smoke.py`) parses,
   normalizes event time, and routes events by source (Phase 3.4–3.6,
   preserved).
3. The new `streaming/correlation/engine.py` evaluates one USGS event against
   one GDACS event and returns an explainable `CorrelationResult`.
4. Open-Meteo remains an independent context source; no artificial
   USGS/GDACS/Open-Meteo correlation is forced (see Section 14).

### Event-time semantics preserved

- USGS `event_time` = earthquake origin time. Used for temporal comparison.
- GDACS `event_time` = notification/update time (`datemodified`/`pubDate`).
  **Not** used as hazard onset. The GDACS `active_from`/`active_to` interval is
  used for temporal compatibility when valid and available.
- Open-Meteo `event_time`/`valid_time` = forecast valid time, possibly in the
  future. Never advances USGS watermarks and is not used in correlation.

No GDACS notification timestamp is assigned as a USGS event-time timestamp.
No future Open-Meteo forecast timestamp advances USGS watermarks.

### State and integration

The core engine is stateless and pure (no I/O, no network, no randomness).
No unbounded in-memory state is introduced. A stateful Flink cross-source join
(keyed by geographic cell with TTL cleanup) is documented as a recommended
next step but is **not** wired into the running job by default, so Phase 3.6
USGS watermark/window behaviour is unchanged.

No new Kafka topic or persistent sink is introduced in this phase.

## 3. Files created and modified

### Created

| Path | Purpose |
|---|---|
| `streaming/correlation/__init__.py` | Package public API |
| `streaming/correlation/config.py` | `CorrelationConfig` with env-var loading and validation |
| `streaming/correlation/geometry.py` | WGS84 validation, Haversine distance, point-to-bbox distance |
| `streaming/correlation/temporal.py` | UTC normalization, active-interval extraction, temporal compatibility |
| `streaming/correlation/semantic.py` | Hazard-type semantic compatibility |
| `streaming/correlation/result.py` | `CorrelationResult` dataclass and confidence level mapping |
| `streaming/correlation/engine.py` | `Correlator` / `correlate_pair`: deterministic correlation evaluation |
| `tests/test_correlation_engine.py` | 83 unit tests (semantic, geographic, temporal, correlation) |
| `docs/phase-3.7-cross-source-correlation.md` | This document |

### Modified

No existing files were modified. Phase 3.6 behaviour is preserved intact.

## 4. Correlation rules

The evaluator applies four gates in order: semantic, geographic, temporal,
then confidence. A pair must pass every applicable gate to be confirmed.

### Gate A — Semantic compatibility

- USGS `event_type` must be `earthquake_observed`.
- GDACS `payload.hazard_type_code` must be a recognized earthquake code
  (`EQ`, case-insensitive).
- Other GDACS hazard codes (drought, tropical cyclone, flood, ...) and
  missing/unknown codes are rejected with reason `semantic_incompatible`.

### Gate B — Geographic compatibility

- USGS `payload.latitude`/`payload.longitude` must be finite and within
  [-90, 90] / [-180, 180].
- GDACS geometry: prefer `payload.latitude`/`payload.longitude` point; fall
  back to `payload.bbox` in GDACS order `[lonmin, lonmax, latmin, latmax]`.
  All coordinates and bbox ordering are validated; malformed geometry is
  rejected safely.
- Distance: Haversine great-circle (point-to-point) or point-to-nearest-point
  on bbox boundary (0 km when the point is inside the box).
- Threshold: configurable `max_distance_km` (default 50 km). Pairs beyond the
  threshold are rejected with reason `geographic_exceeds_threshold`.
- A degree difference is never treated as a fixed distance in kilometres.

### Gate C — Temporal compatibility

- USGS `event_time` (origin time, UTC epoch ms).
- GDACS `active_from`/`active_to` (UTC epoch ms) when both present and valid;
  `active_from` must not be after `active_to`.
- The USGS origin time must fall within `[active_from - tolerance,
  active_to + tolerance]`, where `tolerance` is configurable
  (`temporal_tolerance_seconds`, default 0).
- Missing or invalid interval → rejected with reason `temporal_missing`. No
  occurrence time is invented.
- All comparisons are normalized to UTC.

### Gate D — Confidence and status

A documented confidence score in [0, 1] (rounded to 2 decimals) combines:

- geographic factor: `1 - distance/max_distance` (1.0 at zero distance, 0.0 at
  threshold);
- temporal factor: 1.0 when inside the strict interval, reduced when inside
  only via tolerance, 0.0 otherwise;
- completeness factor: 0.25 each for USGS magnitude, GDACS alert level, GDACS
  active interval, GDACS point (max 1.0).

`score = round(geographic * temporal * (0.5 + 0.5 * completeness), 2)`.

Status:
- `confirmed` when `score >= min_confidence_confirmed` (default 0.7) and no
  rejection reasons.
- `potential` when `score >= min_confidence_potential` (default 0.4).
- `rejected` otherwise (with explicit `rejection_reasons`).

This is a first-stage co-occurrence signal, not proof of causality.

## 5. Semantic compatibility

Implemented in `streaming/correlation/semantic.py`:

```python
is_semantically_compatible(usgs_event_type, gdacs_hazard_type_code)
```

Returns `True` only when `usgs_event_type == "earthquake_observed"` and the
GDACS hazard code (case-insensitive, trimmed) is in `{EQ}`. All other
combinations return `False`. The recognized codes are explicit; unknown codes
never produce a positive match.

## 6. Geographic calculation and thresholds

Implemented in `streaming/correlation/geometry.py`.

### Validation

- `validate_latitude` / `validate_longitude`: finite int/float (not bool)
  within [-90, 90] / [-180, 180].
- `parse_gdacs_bbox`: sequence of four finite numbers in GDACS order
  `[lonmin, lonmax, latmin, latmax]`; requires `lonmin <= lonmax` and
  `latmin <= latmax`.

### Distance

- `haversine_distance_km(lat1, lon1, lat2, lon2, earth_radius_km)`:
  great-circle distance using the Haversine formula, default Earth radius
  6371 km.
- `point_to_bbox_distance_km`: 0 km when the point is inside/on the box;
  otherwise Haversine to the clamped (lat, lon) on the box boundary.
- `geographic_distance_km`: returns `(distance_km, method)` with method
  `haversine_point_to_point` or `haversine_point_to_bbox`; `None` when no
  usable GDACS geometry.

### Threshold

`max_distance_km` is configurable (default 50 km, consistent with the Phase 2
candidate radius discussed in `docs/phase-3-flink-design.md`). It is read from
`CORRELATION_MAX_DISTANCE_KM` and validated as a positive finite number.

## 7. Temporal compatibility and timestamp semantics

Implemented in `streaming/correlation/temporal.py`.

- `parse_event_time_ms(event)`: parses `event_time` to UTC epoch milliseconds
  using the existing `streaming.event_time.normalize_event_time`.
- `extract_active_interval(payload)`: returns an `ActiveInterval` only when
  both `active_from` and `active_to` are present, parseable, and ordered.
- `is_temporally_compatible(usgs_ms, interval, tolerance_seconds)`: True when
  the USGS origin time lies within the tolerance-extended interval.
- `temporal_overlap_seconds`: signed offset to the nearest interval bound
  (0 when inside, negative before, positive after).

GDACS `event_time` (notification time) is deliberately **not** used as the
occurrence time. Timestamps are normalized to UTC; timezone offsets are
handled by `normalize_event_time`.

## 8. Confidence scoring methodology

Implemented in `streaming/correlation/engine.py`.

Factors (each in [0, 1]):

| Factor | Rule |
|---|---|
| geographic | `max(0, 1 - distance_km / max_distance_km)`; 0 when no geometry |
| temporal | 1.0 inside strict interval; reduced within tolerance; 0.0 otherwise |
| completeness | +0.25 each for USGS magnitude, GDACS alert_level, GDACS interval, GDACS point |

```
score = round(geographic * temporal * (0.5 + 0.5 * completeness), 2)
```

The score is deterministic: same inputs → same score. No randomness, no LLM.

Confidence levels:

| Level | Condition |
|---|---|
| high | `score >= min_confidence_confirmed` (default 0.7) |
| medium | `score >= min_confidence_potential` (default 0.4) |
| low | `0 < score < min_confidence_potential` |
| none | `score == 0.0` |

Status (`confirmed` / `potential` / `rejected`) combines score with explicit
rejection reasons. A rejected pair always lists `rejection_reasons`.

## 9. Configuration variables and defaults

Implemented in `streaming/correlation/config.py` (`CorrelationConfig`).

| Variable | Default | Role |
|---|---|---|
| `CORRELATION_MAX_DISTANCE_KM` | `50.0` | Max great-circle distance km for a geographic match |
| `CORRELATION_TEMPORAL_TOLERANCE_SECONDS` | `0` | Seconds added to each end of the GDACS active interval |
| `CORRELATION_MIN_CONFIDENCE_CONFIRMED` | `0.7` | Minimum score for `confirmed` status |
| `CORRELATION_MIN_CONFIDENCE_POTENTIAL` | `0.4` | Minimum score for `potential` status |
| `CORRELATION_EARTH_RADIUS_KM` | `6371.0` | Earth radius for Haversine |

Values are loaded from `os.environ` via `CorrelationConfig.from_environ()` and
validated explicitly; invalid values raise `CorrelationConfigError`.
`min_confidence_potential` must not exceed `min_confidence_confirmed`.

## 10. How to run the unit tests

From the repository root (PowerShell):

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests/test_correlation_engine.py
```

To run the complete suite (regression):

```powershell
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m pip check
.\.venv\Scripts\python.exe -m py_compile streaming/correlation/*.py tests/test_correlation_engine.py
git diff --check
```

No Docker, Kafka, or network access is required.

## 11. How to run or validate the integration

The engine is imported and called directly:

```python
from streaming.correlation import correlate_pair, CorrelationConfig

usgs = {
    "event_id": "usgs:us7000example:version",
    "source": "usgs",
    "event_type": "earthquake_observed",
    "event_time": "2026-12-25T12:00:00Z",
    "payload": {"latitude": 40.7, "longitude": -73.9, "magnitude": 4.2},
}
gdacs = {
    "event_id": "gdacs:EQ:123:4:version",
    "source": "gdacs",
    "event_type": "disaster_notification",
    "event_time": "2026-12-25T12:00:00Z",
    "payload": {
        "hazard_type_code": "EQ",
        "gdacs_event_id": "123",
        "gdacs_episode_id": "4",
        "latitude": 40.7,
        "longitude": -73.9,
        "active_from": "2026-12-25T11:00:00Z",
        "active_to": "2026-12-25T13:00:00Z",
        "alert_level": "Orange",
    },
}

result = correlate_pair(usgs, gdacs)
print(result.to_dict())
```

### Flink integration

The engine is pure and importable from a PyFlink operator. A stateful
cross-source join would:

- Key both USGS and GDACS streams by a coarse geographic cell.
- Keep GDACS active intervals in bounded keyed state with processing-time TTL
  cleanup.
- On each USGS event, look up GDACS state in the same/neighbouring cells and
  call `correlate_pair`.

This is **not** wired into `streaming/jobs/kafka_source_smoke.py` by default,
so Phase 3.6 behaviour is unchanged. Wiring it is a recommended next step
(Section 15) and would require a separate approval because it introduces
stateful cross-source joins and state-lifecycle decisions not yet specified.

## 12. Actual test results

Run on branch `feature/phase-2-ingestion`, commit `0f42af3`, with the Python
virtual environment at `.venv` (Python 3.11.9), Windows 11, PowerShell.

| Check | Result |
|---|---|
| `pytest -q tests/test_correlation_engine.py` | 83 passed |
| `pytest -q` (full suite) | 351 passed (268 pre-existing + 83 new) |
| `pip check` | No broken requirements found |
| `py_compile` (new modules + tests) | OK |
| `git diff --check` | OK (no whitespace/conflict markers) |

All tests are pure-Python unit tests. No Docker/Kafka integration test was
run for Phase 3.7; the engine is deliberately decoupled from the Flink runtime
so it is unit-testable without those services.

## 13. Limitations and known risks

- **Correlation ≠ causation.** A confirmed match is a first-stage co-occurrence
  signal, not a verified causal relationship or independent confirmation.
- **GDACS active dates may be broader than hazard onset.** The connector does
  not expose a distinct, verified hazard-onset field, so `active_from`/`active_to`
  are used as the best available interval with no onset inference.
- **Open-Meteo forecasts are not correlated.** Forecast `valid_time` may be in
  the future and is treated as context data only.
- **Geometry is approximate.** GDACS point/bbox may be absent, conflicting, or
  broad; missing geometry leads to rejection, not a guess.
- **No Flink state or checkpointing.** The engine is stateless; a production
  streaming join needs bounded keyed state with TTL and cleanup, which is not
  yet implemented.
- **No deduplication across the at-least-once Outbox.** Downstream consumers
  should deduplicate correlation results by `correlation_id` (deterministic,
  stable on reprocessing).
- **Confidence thresholds are uncalibrated.** Defaults (50 km, 0.7/0.4) are
  initial values to be calibrated against reviewed data.
- **Kafka broker health.** During Phase 3.6 integration the Docker broker
  healthcheck reported `unhealthy` with 10s timeouts; this predates Phase 3.7
  and must be re-verified before any Kafka-dependent integration.

## 14. What is deliberately not implemented

- No USGS/GDACS/Open-Meteo three-way correlation (Open-Meteo remains an
  independent context source).
- No new Kafka topic or persistent sink.
- No stateful Flink cross-source join, keyed state, TTL, or checkpoints.
- No dead-letter topic or quarantine output.
- No LLM-based or ML-based correlation; no random confidence values.
- No inference of GDACS hazard onset from notification time.
- No modification to Phase 3.6 USGS watermark/window behaviour.

## 15. Next recommended phase

1. Implement the stateful Flink cross-source join (bounded keyed state by
   geographic cell, GDACS active-interval state with processing-time TTL,
   cleanup strategy) and wire `correlate_pair` into the job behind a feature
   flag, preserving Phase 3.6 behaviour by default.
2. Calibrate `max_distance_km`, tolerance, and confidence thresholds against
   reviewed USGS/GDACS event pairs.
3. Add deduplication of correlation results by `correlation_id` downstream.
4. Document the Flink integration with measured memory and checkpoint behaviour
   under the existing WSL memory limit.
