"""Geographic validation and distance calculations for correlation.

Strategies implemented:
- WGS84 point validation (latitude [-90, 90], longitude [-180, 180]).
- Point-to-point great-circle distance using the Haversine formula.
- Point-to-bounding-box distance: zero when the point lies inside the box,
  otherwise the Haversine distance to the closest point on the box boundary.

The GDACS connector stores a valid bbox as [lonmin, lonmax, latmin, latmax]
(see ingestion/connectors/gdacs.py:_normalize_geometry). This module respects
that axis order.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Sequence

MAX_LATITUDE = 90.0
MAX_LONGITUDE = 180.0


class GeometryError(ValueError):
    """A geographic value is missing, malformed, or out of range."""


def is_finite_number(value: object) -> bool:
    """Return True when value is a real, finite int/float (not bool)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    return math.isfinite(float(value))


def validate_latitude(value: object, field_name: str = "latitude") -> float:
    """Return a validated latitude or raise GeometryError."""
    if not is_finite_number(value):
        raise GeometryError(f"{field_name} must be a finite number")
    number = float(value)
    if not -MAX_LATITUDE <= number <= MAX_LATITUDE:
        raise GeometryError(
            f"{field_name} must be within [-{MAX_LATITUDE}, {MAX_LATITUDE}]"
        )
    return number


def validate_longitude(value: object, field_name: str = "longitude") -> float:
    """Return a validated longitude or raise GeometryError."""
    if not is_finite_number(value):
        raise GeometryError(f"{field_name} must be a finite number")
    number = float(value)
    if not -MAX_LONGITUDE <= number <= MAX_LONGITUDE:
        raise GeometryError(
            f"{field_name} must be within [-{MAX_LONGITUDE}, {MAX_LONGITUDE}]"
        )
    return number


def validate_usgs_point(
    payload: dict,
) -> tuple[float, float]:
    """Extract and validate a USGS (latitude, longitude) point.

    USGS GeoJSON coordinates are [longitude, latitude]; the normalized payload
    stores them under payload.latitude / payload.longitude.
    """
    latitude = validate_latitude(payload.get("latitude"), "usgs.payload.latitude")
    longitude = validate_longitude(payload.get("longitude"), "usgs.payload.longitude")
    return latitude, longitude


@dataclass(frozen=True)
class BoundingBox:
    """A validated bounding box.

    Fields follow the GDACS connector convention: [lonmin, lonmax, latmin, latmax].
    """

    lonmin: float
    lonmax: float
    latmin: float
    latmax: float

    def __post_init__(self) -> None:
        if self.lonmin > self.lonmax or self.latmin > self.latmax:
            raise GeometryError(
                "bbox ordering must satisfy lonmin<=lonmax and latmin<=latmax"
            )


def parse_gdacs_bbox(value: object, field_name: str = "gdacs.payload.bbox") -> BoundingBox:
    """Parse and validate a GDACS bounding box.

    Accepts a sequence of four finite numbers in GDACS order
    [lonmin, lonmax, latmin, latmax].
    """
    if not isinstance(value, (list, tuple)) or len(value) != 4:
        raise GeometryError(f"{field_name} must be a sequence of four numbers")
    parts = []
    for index, raw in enumerate(value):
        if not is_finite_number(raw):
            raise GeometryError(f"{field_name} value {index} must be a finite number")
        number = float(raw)
        is_longitude = index < 2
        lo, hi = (
            (-MAX_LONGITUDE, MAX_LONGITUDE)
            if is_longitude
            else (-MAX_LATITUDE, MAX_LATITUDE)
        )
        if not lo <= number <= hi:
            raise GeometryError(
                f"{field_name} value {index} must be within [{lo}, {hi}]"
            )
        parts.append(number)
    return BoundingBox(
        lonmin=parts[0], lonmax=parts[1], latmin=parts[2], latmax=parts[3]
    )


def extract_gdacs_geometry(
    payload: dict,
) -> tuple[tuple[float, float] | None, BoundingBox | None]:
    """Extract the best available GDACS geometry.

    Prefers a valid point (latitude/longitude). Falls back to a valid bounding
    box. Returns (point, bbox) where either may be None.
    """
    point: tuple[float, float] | None = None
    lat = payload.get("latitude")
    lon = payload.get("longitude")
    if is_finite_number(lat) and is_finite_number(lon):
        try:
            point = (validate_latitude(lat, "gdacs.payload.latitude"),
                     validate_longitude(lon, "gdacs.payload.longitude"))
        except GeometryError:
            point = None

    bbox: BoundingBox | None = None
    raw_bbox = payload.get("bbox")
    if raw_bbox is not None:
        try:
            bbox = parse_gdacs_bbox(raw_bbox, "gdacs.payload.bbox")
        except GeometryError:
            bbox = None

    return point, bbox


def haversine_distance_km(
    lat1: float,
    lon1: float,
    lat2: float,
    lon2: float,
    earth_radius_km: float = 6371.0,
) -> float:
    """Great-circle distance between two WGS84 points in kilometres."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    delta_phi = math.radians(lat2 - lat1)
    delta_lambda = math.radians(lon2 - lon1)

    a = (
        math.sin(delta_phi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(delta_lambda / 2.0) ** 2
    )
    a = min(1.0, max(0.0, a))
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))
    return earth_radius_km * c


def point_to_bbox_distance_km(
    lat: float,
    lon: float,
    bbox: BoundingBox,
    earth_radius_km: float = 6371.0,
) -> float:
    """Haversine distance from a point to a bounding box.

    Returns 0.0 when the point lies inside or on the box boundary. Otherwise
    returns the distance to the closest point on the box boundary (clamped
    latitude/longitude, then Haversine to that clamped point).
    """
    clamped_lat = min(max(lat, bbox.latmin), bbox.latmax)
    clamped_lon = min(max(lon, bbox.lonmin), bbox.lonmax)
    if clamped_lat == lat and clamped_lon == lon:
        return 0.0
    return haversine_distance_km(lat, lon, clamped_lat, clamped_lon, earth_radius_km)


def geographic_distance_km(
    usgs_lat: float,
    usgs_lon: float,
    gdacs_point: tuple[float, float] | None,
    gdacs_bbox: BoundingBox | None,
    earth_radius_km: float = 6371.0,
) -> tuple[float | None, str]:
    """Compute the best available geographic distance.

    Returns (distance_km, method). distance_km is None when no usable GDACS
    geometry exists. method describes the strategy used.
    """
    if gdacs_point is not None:
        point_lat, point_lon = gdacs_point
        distance = haversine_distance_km(
            usgs_lat, usgs_lon, point_lat, point_lon, earth_radius_km
        )
        return distance, "haversine_point_to_point"
    if gdacs_bbox is not None:
        distance = point_to_bbox_distance_km(
            usgs_lat, usgs_lon, gdacs_bbox, earth_radius_km
        )
        return distance, "haversine_point_to_bbox"
    return None, "no_usable_geometry"
