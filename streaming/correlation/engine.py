"""Deterministic cross-source correlation engine.

Evaluates one USGS earthquake event against one GDACS disaster notification
using explicit semantic, geographic and temporal rules. Produces an explainable
CorrelationResult with a stable, deterministic correlation ID.

The engine is pure: it performs no I/O, no network calls, no LLM invocation,
and no randomness. Reprocessing the same input pair yields the same result.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from typing import Any

from streaming.correlation.config import CorrelationConfig
from streaming.correlation.geometry import (
    BoundingBox,
    extract_gdacs_geometry,
    geographic_distance_km,
    validate_usgs_point,
)
from streaming.correlation.result import (
    CorrelationResult,
    confidence_level_from_score,
)
from streaming.correlation.semantic import is_semantically_compatible
from streaming.correlation.temporal import (
    ActiveInterval,
    extract_active_interval,
    is_temporally_compatible,
    parse_event_time_ms,
    temporal_overlap_seconds,
)

CORRELATION_TYPE = "usgs_gdacs_earthquake"
RULE_VERSION = "1.0"


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _stable_correlation_id(
    usgs_event_id: str,
    gdacs_event_id: str,
    evidence: dict[str, Any],
) -> str:
    """Content-stable identifier: reprocessing the same pair yields the same ID."""
    canonical = json.dumps(
        {
            "usgs_event_id": usgs_event_id,
            "gdacs_event_id": gdacs_event_id,
            "rule_version": RULE_VERSION,
            "evidence": evidence,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def _geographic_confidence_factor(distance_km: float | None, max_distance_km: float) -> float:
    """Linear falloff from 1.0 at zero distance to 0.0 at max_distance_km."""
    if distance_km is None:
        return 0.0
    if distance_km <= 0.0:
        return 1.0
    ratio = distance_km / max_distance_km
    return max(0.0, 1.0 - ratio)


def _temporal_confidence_factor(
    is_compatible: bool,
    difference_seconds: int | None,
    tolerance_seconds: int,
) -> float:
    """Temporal confidence: exact interval containment is best; tolerance edges less so."""
    if not is_compatible:
        return 0.0
    if difference_seconds is None or difference_seconds == 0:
        return 1.0
    if tolerance_seconds <= 0:
        return 1.0
    # Within tolerance but outside the strict interval: reduced confidence.
    abs_diff = abs(difference_seconds)
    if abs_diff <= tolerance_seconds:
        return max(0.0, 1.0 - (abs_diff / max(1, tolerance_seconds)))
    return 0.0


def _source_completeness_factor(
    usgs_has_magnitude: bool,
    gdacs_has_alert_level: bool,
    gdacs_has_interval: bool,
    gdacs_has_point: bool,
) -> float:
    """Reward complete source evidence without fabricating missing data."""
    score = 0.0
    if usgs_has_magnitude:
        score += 0.25
    if gdacs_has_alert_level:
        score += 0.25
    if gdacs_has_interval:
        score += 0.25
    if gdacs_has_point:
        score += 0.25
    return score


def _confidence_score(
    geographic_factor: float,
    temporal_factor: float,
    completeness_factor: float,
) -> float:
    """Combine documented factors into a deterministic score in [0, 1]."""
    score = geographic_factor * temporal_factor * (0.5 + 0.5 * completeness_factor)
    return round(min(1.0, max(0.0, score)), 2)


class Correlator:
    """Evaluate USGS/GDACS event pairs with a fixed configuration."""

    def __init__(self, config: CorrelationConfig | None = None) -> None:
        self.config = config or CorrelationConfig()

    def correlate(
        self,
        usgs_event: dict[str, Any],
        gdacs_event: dict[str, Any],
        correlated_at: str | None = None,
    ) -> CorrelationResult:
        """Evaluate one pair and return an explainable result."""

        usgs_event_id = usgs_event.get("event_id", "")
        gdacs_event_id = gdacs_event.get("event_id", "")
        usgs_payload = usgs_event.get("payload", {}) or {}
        gdacs_payload = gdacs_event.get("payload", {}) or {}

        rejection_reasons: list[str] = []
        evidence: dict[str, Any] = {
            "rule_version": RULE_VERSION,
            "usgs_event_type": usgs_event.get("event_type"),
            "gdacs_hazard_type_code": gdacs_payload.get("hazard_type_code"),
            "usgs_event_time": usgs_event.get("event_time"),
            "gdacs_event_time": gdacs_event.get("event_time"),
            "gdacs_active_from": gdacs_payload.get("active_from"),
            "gdacs_active_to": gdacs_payload.get("active_to"),
        }

        # --- Semantic compatibility ---
        semantic_ok = is_semantically_compatible(
            usgs_event.get("event_type"),
            gdacs_payload.get("hazard_type_code"),
        )
        evidence["semantic_compatible"] = semantic_ok
        if not semantic_ok:
            rejection_reasons.append(
                "semantic_incompatible: usgs event_type is not earthquake_observed "
                "or gdacs hazard_type_code is not a recognized earthquake code"
            )

        # --- Geographic compatibility ---
        distance_km: float | None = None
        geo_method = "not_evaluated"
        geo_ok = False
        gdacs_point: tuple[float, float] | None = None
        gdacs_bbox: BoundingBox | None = None

        try:
            usgs_lat, usgs_lon = validate_usgs_point(usgs_payload)
            evidence["usgs_latitude"] = usgs_lat
            evidence["usgs_longitude"] = usgs_lon
            gdacs_point, gdacs_bbox = extract_gdacs_geometry(gdacs_payload)
            if gdacs_point is not None:
                evidence["gdacs_point"] = {"latitude": gdacs_point[0], "longitude": gdacs_point[1]}
            if gdacs_bbox is not None:
                evidence["gdacs_bbox"] = {
                    "lonmin": gdacs_bbox.lonmin,
                    "lonmax": gdacs_bbox.lonmax,
                    "latmin": gdacs_bbox.latmin,
                    "latmax": gdacs_bbox.latmax,
                }
            if usgs_lat is not None and usgs_lon is not None:
                distance_km, geo_method = geographic_distance_km(
                    usgs_lat,
                    usgs_lon,
                    gdacs_point,
                    gdacs_bbox,
                    self.config.earth_radius_km,
                )
                evidence["geographic_method"] = geo_method
                evidence["max_distance_km"] = self.config.max_distance_km
                if distance_km is not None:
                    evidence["distance_km"] = round(distance_km, 2)
                    geo_ok = distance_km <= self.config.max_distance_km
                    if not geo_ok:
                        rejection_reasons.append(
                            f"geographic_exceeds_threshold: distance {round(distance_km, 2)} km "
                            f"> max {self.config.max_distance_km} km"
                        )
                else:
                    rejection_reasons.append(
                        "geographic_missing: no usable GDACS point or bounding box"
                    )
            else:
                rejection_reasons.append(
                    "geographic_missing: invalid or missing USGS coordinates"
                )
        except Exception as exc:  # never crash the pipeline on malformed input
            rejection_reasons.append(f"geographic_error: {exc}")
            geo_method = "error"
            evidence["geographic_method"] = geo_method

        evidence["geographic_compatible"] = geo_ok
        evidence["geographic_method"] = geo_method

        # --- Temporal compatibility ---
        temporal_ok = False
        difference_seconds: int | None = None
        interval: ActiveInterval | None = None

        try:
            usgs_event_time_ms = parse_event_time_ms(usgs_event, "event_time")
            interval = extract_active_interval(gdacs_payload)
            evidence["gdacs_has_active_interval"] = interval is not None
            temporal_ok = is_temporally_compatible(
                usgs_event_time_ms,
                interval,
                self.config.temporal_tolerance_seconds,
            )
            difference_seconds = temporal_overlap_seconds(usgs_event_time_ms, interval)
            evidence["temporal_difference_seconds"] = difference_seconds
            evidence["tolerant_within_seconds"] = self.config.temporal_tolerance_seconds
            if interval is None:
                rejection_reasons.append(
                    "temporal_missing: gdacs active_from/active_to interval is absent or invalid "
                    "and no occurrence time is inferred"
                )
        except Exception as exc:
            rejection_reasons.append(f"temporal_error: {exc}")

        evidence["temporal_compatible"] = temporal_ok

        # --- Confidence scoring ---
        usgs_has_magnitude = isinstance(
            usgs_payload.get("magnitude"), (int, float)
        ) and not isinstance(usgs_payload.get("magnitude"), bool)
        gdacs_has_alert_level = isinstance(
            gdacs_payload.get("alert_level"), str
        ) and bool(gdacs_payload.get("alert_level").strip())
        gdacs_has_interval = interval is not None
        gdacs_has_point = gdacs_point is not None

        geographic_factor = _geographic_confidence_factor(
            distance_km, self.config.max_distance_km
        )
        temporal_factor = _temporal_confidence_factor(
            temporal_ok, difference_seconds, self.config.temporal_tolerance_seconds
        )
        completeness_factor = _source_completeness_factor(
            usgs_has_magnitude,
            gdacs_has_alert_level,
            gdacs_has_interval,
            gdacs_has_point,
        )

        confidence = _confidence_score(
            geographic_factor, temporal_factor, completeness_factor
        )
        evidence["confidence_factors"] = {
            "geographic": round(geographic_factor, 2),
            "temporal": round(temporal_factor, 2),
            "completeness": round(completeness_factor, 2),
        }

        # --- Status ---
        if rejection_reasons:
            status = "rejected"
        elif confidence >= self.config.min_confidence_confirmed:
            status = "confirmed"
        elif confidence >= self.config.min_confidence_potential:
            status = "potential"
        else:
            status = "rejected"
            rejection_reasons.append(
                f"confidence_below_threshold: score {confidence} "
                f"< potential {self.config.min_confidence_potential}"
            )

        level = confidence_level_from_score(
            confidence,
            self.config.min_confidence_confirmed,
            self.config.min_confidence_potential,
        )

        correlated_at = correlated_at or _utc_now_iso()
        correlation_id = _stable_correlation_id(usgs_event_id, gdacs_event_id, evidence)

        return CorrelationResult(
            correlation_id=correlation_id,
            correlation_type=CORRELATION_TYPE,
            usgs_event_id=usgs_event_id,
            gdacs_event_id=gdacs_event_id,
            correlated_at=correlated_at,
            status=status,
            confidence_score=confidence,
            confidence_level=level,
            temporal_match=temporal_ok,
            geographic_match=geo_ok,
            distance_km=round(distance_km, 2) if distance_km is not None else None,
            temporal_difference_seconds=difference_seconds,
            evidence=evidence,
            rejection_reasons=rejection_reasons,
        )


def correlate_pair(
    usgs_event: dict[str, Any],
    gdacs_event: dict[str, Any],
    config: CorrelationConfig | None = None,
    correlated_at: str | None = None,
) -> CorrelationResult:
    """Convenience function: evaluate one pair with default/optional config."""
    correlator = Correlator(config)
    return correlator.correlate(usgs_event, gdacs_event, correlated_at=correlated_at)
