"""Semantic compatibility between hazard types.

USGS earthquake_observed events correlate only with GDACS earthquake hazard
notifications (hazard_type_code == "EQ"). Other GDACS hazard categories and
missing/unknown codes do not produce a positive match.
"""

from __future__ import annotations

# GDACS hazard type codes that are semantically compatible with USGS
# earthquake_observed events. GDACS uses short upper-case codes such as EQ.
EARTHQUAKE_HAZARD_CODES = frozenset({"EQ"})


def is_semantically_compatible(
    usgs_event_type: object,
    gdacs_hazard_type_code: object,
) -> bool:
    """Return True when a USGS event and GDACS notification can correlate.

    Requires usgs event_type == "earthquake_observed" and a recognized GDACS
    earthquake hazard code. Unknown or missing codes return False.
    """
    if usgs_event_type != "earthquake_observed":
        return False
    if not isinstance(gdacs_hazard_type_code, str) or not gdacs_hazard_type_code.strip():
        return False
    return gdacs_hazard_type_code.strip().upper() in EARTHQUAKE_HAZARD_CODES
