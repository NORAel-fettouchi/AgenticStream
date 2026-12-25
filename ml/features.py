"""Deterministic feature extraction for AgenticStream (Phase 4.2).

Pure functions: no I/O, no DB, no ML. Each returns a dict of numeric/bool
features with documented semantics.
"""

from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import Any

HAZARD_CODES = {"EQ": 0, "DR": 1, "TC": 2, "FL": 3}
MAGNITUDE_TYPES = {"ml": 0, "mb": 1, "mw": 2}
ALERT_LEVELS = {"Green": 0, "Orange": 1, "Red": 2}

MISSING_NUMERIC = 0.0
MISSING_DEPTH = -1.0
MISSING_MAG_TYPE = -1
MISSING_HAZARD = -1
MISSING_ALERT = -1


def _safe_float(value: Any, default: float = MISSING_NUMERIC) -> float:
    if isinstance(value, bool) or value is None:
        return default
    try:
        f = float(value)
    except (TypeError, ValueError):
        return default
    if not math.isfinite(f):
        return default
    return f


def _parse_iso(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def extract_usgs_features(event: dict[str, Any]) -> dict[str, Any]:
    payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
    dt = _parse_iso(event.get("event_time"))
    mag_type_raw = payload.get("magnitude_type")
    mag_type = MAGNITUDE_TYPES.get(str(mag_type_raw).lower() if mag_type_raw is not None else "", MISSING_MAG_TYPE)
    depth = payload.get("depth_km")
    depth_val = _safe_float(depth, MISSING_DEPTH) if depth is not None else MISSING_DEPTH
    if depth is not None and depth_val == MISSING_NUMERIC and not isinstance(depth, (int, float)):
        depth_val = MISSING_DEPTH
    # Actually ensure: if depth present but None -> sentinel
    if depth is None:
        depth_val = MISSING_DEPTH
    return {
        "usgs_magnitude": _safe_float(payload.get("magnitude"), 0.0),
        "usgs_depth_km": depth_val,
        "usgs_latitude": _safe_float(payload.get("latitude"), 0.0),
        "usgs_longitude": _safe_float(payload.get("longitude"), 0.0),
        "usgs_event_hour": dt.hour if dt else 0,
        "usgs_event_dayofweek": dt.weekday() if dt else 0,
        "usgs_magnitude_type": mag_type,
    }


def extract_gdacs_features(event: dict[str, Any]) -> dict[str, Any]:
    payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
    hazard = payload.get("hazard_type_code")
    hazard_code = HAZARD_CODES.get(str(hazard).upper() if hazard is not None else "", MISSING_HAZARD)
    alert = payload.get("alert_level")
    alert_level = ALERT_LEVELS.get(str(alert) if alert is not None else "", MISSING_ALERT)
    active_from = _parse_iso(payload.get("active_from"))
    active_to = _parse_iso(payload.get("active_to"))
    has_interval = active_from is not None and active_to is not None and active_to >= active_from
    duration = 0.0
    if has_interval:
        duration = (active_to - active_from).total_seconds() / 3600.0
    is_current = payload.get("is_current")
    return {
        "gdacs_hazard_code": hazard_code,
        "gdacs_alert_level": alert_level,
        "gdacs_has_active_interval": 1 if has_interval else 0,
        "gdacs_active_duration_hours": duration,
        "gdacs_is_current": 1 if is_current is True else 0,
        "gdacs_latitude": _safe_float(payload.get("latitude"), 0.0),
        "gdacs_longitude": _safe_float(payload.get("longitude"), 0.0),
    }


def extract_correlation_features(result: dict[str, Any]) -> dict[str, Any]:
    status = result.get("status")
    status_code = {"rejected": 0, "potential": 1, "confirmed": 2}.get(str(status).lower() if status is not None else "", 0)
    distance = result.get("distance_km")
    distance_val = _safe_float(distance, -1.0) if distance is not None else -1.0
    if distance is None:
        distance_val = -1.0
    return {
        "corr_confidence_score": _safe_float(result.get("confidence_score"), 0.0),
        "corr_distance_km": distance_val,
        "corr_temporal_match": 1 if result.get("temporal_match") else 0,
        "corr_geographic_match": 1 if result.get("geographic_match") else 0,
        "corr_status": status_code,
        "corr_temporal_difference_s": _safe_float(result.get("temporal_difference_seconds"), 0.0),
    }


def extract_spatial_context(
    events: list[dict[str, Any]], target: dict[str, Any], radius_km: float = 50.0, window_hours: float = 24.0
) -> dict[str, Any]:
    """Count nearby events within radius and time window."""
    from streaming.correlation.geometry import haversine_distance_km as haversine_km
    target_lat = None
    target_lon = None
    payload = target.get("payload") if isinstance(target.get("payload"), dict) else {}
    try:
        target_lat = float(payload.get("latitude"))
        target_lon = float(payload.get("longitude"))
    except (TypeError, ValueError):
        target_lat = None
        target_lon = None
    target_dt = _parse_iso(target.get("event_time"))

    usgs_count = 0
    gdacs_count = 0
    max_mag = 0.0
    has_mag = False
    for ev in events:
        if ev is target:
            continue
        ep = ev.get("payload") if isinstance(ev.get("payload"), dict) else {}
        try:
            lat = float(ep.get("latitude"))
            lon = float(ep.get("longitude"))
        except (TypeError, ValueError):
            continue
        if target_lat is None or target_lon is None:
            continue
        dist = haversine_km(target_lat, target_lon, lat, lon)
        if dist > radius_km:
            continue
        if target_dt is not None:
            ev_dt = _parse_iso(ev.get("event_time"))
            if ev_dt is None:
                continue
            delta = abs((ev_dt - target_dt).total_seconds()) / 3600.0
            if delta > window_hours:
                continue
        src = ev.get("source")
        if src == "usgs":
            usgs_count += 1
            mag = ep.get("magnitude")
            try:
                m = float(mag)
                if not has_mag or m > max_mag:
                    max_mag = m
                    has_mag = True
            except (TypeError, ValueError):
                pass
        elif src == "gdacs":
            gdacs_count += 1
    return {
        "nearby_usgs_count_50km": usgs_count,
        "nearby_gdacs_count_50km": gdacs_count,
        "max_nearby_magnitude": max_mag if has_mag else 0.0,
    }


def feature_id(entity_type: str, entity_id: str, feature_version: str) -> str:
    return f"{entity_type}:{entity_id}:{feature_version}"


FEATURE_VERSION = "1.0"


def extract_features_for_event(event: dict[str, Any], nearby_events: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    source = event.get("source")
    if source == "usgs":
        feats = extract_usgs_features(event)
    elif source == "gdacs":
        feats = extract_gdacs_features(event)
    else:
        feats = {}
    if nearby_events is not None:
        feats.update(extract_spatial_context(nearby_events, event))
    return feats


def extract_features_for_correlation(result: dict[str, Any]) -> dict[str, Any]:
    return extract_correlation_features(result)
