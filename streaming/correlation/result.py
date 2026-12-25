"""Result dataclasses for cross-source correlation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class CorrelationResult:
    """The outcome of evaluating one USGS/GDACS event pair."""

    correlation_id: str
    correlation_type: str
    usgs_event_id: str
    gdacs_event_id: str
    correlated_at: str
    status: str
    confidence_score: float
    confidence_level: str
    temporal_match: bool
    geographic_match: bool
    distance_km: float | None
    temporal_difference_seconds: int | None
    evidence: dict[str, Any]
    rejection_reasons: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Serialize to a plain dict suitable for JSON/logging."""
        return {
            "correlation_id": self.correlation_id,
            "correlation_type": self.correlation_type,
            "usgs_event_id": self.usgs_event_id,
            "gdacs_event_id": self.gdacs_event_id,
            "correlated_at": self.correlated_at,
            "status": self.status,
            "confidence_score": self.confidence_score,
            "confidence_level": self.confidence_level,
            "temporal_match": self.temporal_match,
            "geographic_match": self.geographic_match,
            "distance_km": self.distance_km,
            "temporal_difference_seconds": self.temporal_difference_seconds,
            "evidence": self.evidence,
            "rejection_reasons": list(self.rejection_reasons),
        }


def confidence_level_from_score(
    score: float,
    min_confidence_confirmed: float,
    min_confidence_potential: float,
) -> str:
    """Map a confidence score to a labelled level."""
    if score >= min_confidence_confirmed:
        return "high"
    if score >= min_confidence_potential:
        return "medium"
    if score > 0.0:
        return "low"
    return "none"
