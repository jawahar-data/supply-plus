"""Geospatial helper functions for hub-based enrichment (pure Python, unit-testable)."""

from __future__ import annotations

import math
from typing import Any

EARTH_RADIUS_KM = 6371.0


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Compute great-circle distance in kilometers between two WGS-84 coordinates."""
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = (
        math.sin(dphi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    )
    return round(EARTH_RADIUS_KM * 2.0 * math.atan2(math.sqrt(a), math.sqrt(1.0 - a)), 2)


def find_nearest_hub(
    lat: float,
    lon: float,
    hubs: list[dict[str, Any]],
) -> tuple[str, str, float]:
    """Return (location_id, hub_name, distance_km) for the nearest configured logistics hub."""
    if not hubs:
        raise ValueError("Hub catalog cannot be empty.")

    best_hub = min(
        hubs,
        key=lambda h: haversine_km(lat, lon, float(h["lat"]), float(h["lon"])),
    )
    dist = haversine_km(lat, lon, float(best_hub["lat"]), float(best_hub["lon"]))
    return best_hub["location_id"], best_hub["hub_name"], dist
