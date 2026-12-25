"""Configuration for the cross-source correlation engine.

All values are configurable through environment variables. Defaults are
conservative and documented. Invalid values raise ValueError explicitly.
"""

from __future__ import annotations

import math
import os
from dataclasses import dataclass
from typing import Mapping

DEFAULT_MAX_DISTANCE_KM = 50.0
DEFAULT_TEMPORAL_TOLERANCE_SECONDS = 0
DEFAULT_MIN_CONFIDENCE_CONFIRMED = 0.7
DEFAULT_MIN_CONFIDENCE_POTENTIAL = 0.4
DEFAULT_EARTH_RADIUS_KM = 6371.0


class CorrelationConfigError(ValueError):
    """The correlation configuration is invalid."""


@dataclass(frozen=True)
class CorrelationConfig:
    """Mutable-free configuration for correlation evaluation."""

    max_distance_km: float = DEFAULT_MAX_DISTANCE_KM
    temporal_tolerance_seconds: int = DEFAULT_TEMPORAL_TOLERANCE_SECONDS
    min_confidence_confirmed: float = DEFAULT_MIN_CONFIDENCE_CONFIRMED
    min_confidence_potential: float = DEFAULT_MIN_CONFIDENCE_POTENTIAL
    earth_radius_km: float = DEFAULT_EARTH_RADIUS_KM

    def __post_init__(self) -> None:
        if (
            isinstance(self.max_distance_km, bool)
            or not isinstance(self.max_distance_km, (int, float))
        ):
            raise CorrelationConfigError("max_distance_km must be numeric")
        try:
            distance = float(self.max_distance_km)
        except (OverflowError, TypeError, ValueError) as exc:
            raise CorrelationConfigError("max_distance_km must be numeric") from exc
        if not math.isfinite(distance) or distance <= 0:
            raise CorrelationConfigError("max_distance_km must be a positive finite number")

        if (
            isinstance(self.temporal_tolerance_seconds, bool)
            or not isinstance(self.temporal_tolerance_seconds, int)
            or self.temporal_tolerance_seconds < 0
        ):
            raise CorrelationConfigError(
                "temporal_tolerance_seconds must be a non-negative integer"
            )

        for name, value in (
            ("min_confidence_confirmed", self.min_confidence_confirmed),
            ("min_confidence_potential", self.min_confidence_potential),
        ):
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(float(value))
                or not 0.0 <= float(value) <= 1.0
            ):
                raise CorrelationConfigError(f"{name} must be in [0, 1]")

        if (
            isinstance(self.earth_radius_km, bool)
            or not isinstance(self.earth_radius_km, (int, float))
        ):
            raise CorrelationConfigError("earth_radius_km must be numeric")
        try:
            radius = float(self.earth_radius_km)
        except (OverflowError, TypeError, ValueError) as exc:
            raise CorrelationConfigError("earth_radius_km must be numeric") from exc
        if not math.isfinite(radius) or radius <= 0:
            raise CorrelationConfigError("earth_radius_km must be a positive finite number")

        if self.min_confidence_potential > self.min_confidence_confirmed:
            raise CorrelationConfigError(
                "min_confidence_potential must not exceed min_confidence_confirmed"
            )

    @classmethod
    def from_environ(
        cls, environ: Mapping[str, str] | None = None
    ) -> "CorrelationConfig":
        """Read validated configuration from environment variables."""

        values = os.environ if environ is None else environ

        def read_float(name: str, default: float) -> float:
            raw = values.get(name)
            if raw is None:
                return default
            try:
                return float(raw)
            except ValueError as exc:
                raise CorrelationConfigError(f"{name} must be numeric") from exc

        def read_int(name: str, default: int) -> int:
            raw = values.get(name)
            if raw is None:
                return default
            try:
                return int(raw)
            except ValueError as exc:
                raise CorrelationConfigError(f"{name} must be an integer") from exc

        return cls(
            max_distance_km=read_float(
                "CORRELATION_MAX_DISTANCE_KM", DEFAULT_MAX_DISTANCE_KM
            ),
            temporal_tolerance_seconds=read_int(
                "CORRELATION_TEMPORAL_TOLERANCE_SECONDS",
                DEFAULT_TEMPORAL_TOLERANCE_SECONDS,
            ),
            min_confidence_confirmed=read_float(
                "CORRELATION_MIN_CONFIDENCE_CONFIRMED",
                DEFAULT_MIN_CONFIDENCE_CONFIRMED,
            ),
            min_confidence_potential=read_float(
                "CORRELATION_MIN_CONFIDENCE_POTENTIAL",
                DEFAULT_MIN_CONFIDENCE_POTENTIAL,
            ),
            earth_radius_km=read_float(
                "CORRELATION_EARTH_RADIUS_KM", DEFAULT_EARTH_RADIUS_KM
            ),
        )
