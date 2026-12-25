"""Fetch real weather data from Open-Meteo and publish to SupplyPulse Kafka topics.

- `weather.observations` carries `data_origin = "real"` (unmodified API metrics).
- `weather.alerts` carries `data_origin = "real_derived"` (deterministic threshold rules
  evaluated strictly against real Open-Meteo observations).
"""

from __future__ import annotations

import argparse
import random
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import requests

from ingestion.common import (
    KafkaEventPublisher,
    SchemaRegistry,
    deterministic_event_id,
    load_hubs,
    setup_logger,
    to_utc_iso,
    utc_now,
)

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
CURRENT_FIELDS = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "weather_code",
    "pressure_msl",
    "wind_speed_10m",
    "wind_gusts_10m",
]
RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}
SEVERITY_RANK = {"none": 0, "minor": 1, "moderate": 2, "severe": 3, "extreme": 4}
ALERT_TTL_HOURS = 3


def fetch_open_meteo_batch(
    hubs: list[dict[str, Any]],
    session: requests.Session | None = None,
    timeout_s: float = 15.0,
    max_retries: int = 3,
    base_backoff_s: float = 1.0,
    logger: Any = None,
) -> list[dict[str, Any]]:
    """Fetch current weather for all hubs in a single batched Open-Meteo call with retries."""
    log = logger or setup_logger("weather_collector")
    client = session or requests.Session()
    params = {
        "latitude": ",".join(str(h["lat"]) for h in hubs),
        "longitude": ",".join(str(h["lon"]) for h in hubs),
        "current": ",".join(CURRENT_FIELDS),
        "wind_speed_unit": "kmh",
        "precipitation_unit": "mm",
        "timezone": "UTC",
    }
    headers = {"User-Agent": "SupplyPulse-LocalDev/1.0 (open-meteo-collector)"}

    last_error: Exception | None = None
    for attempt in range(1, max_retries + 1):
        started = time.monotonic()
        try:
            resp = client.get(
                OPEN_METEO_URL,
                params=params,
                headers=headers,
                timeout=timeout_s,
            )
            elapsed_ms = int((time.monotonic() - started) * 1000)

            if resp.status_code in RETRYABLE_STATUS_CODES:
                last_error = requests.HTTPError(
                    f"Retryable HTTP {resp.status_code} from Open-Meteo",
                    response=resp,
                )
                log.warning(
                    "Open-Meteo attempt %d/%d got HTTP %d in %dms; retrying",
                    attempt,
                    max_retries,
                    resp.status_code,
                    elapsed_ms,
                )
            else:
                resp.raise_for_status()
                body = resp.json()
                results = body if isinstance(body, list) else [body]
                if len(results) != len(hubs):
                    raise ValueError(
                        f"Expected {len(hubs)} Open-Meteo location results, got {len(results)}"
                    )
                log.info(
                    "Fetched real weather for %d hubs from Open-Meteo in %dms (attempt %d/%d)",
                    len(results),
                    elapsed_ms,
                    attempt,
                    max_retries,
                )
                return results
        except (requests.Timeout, requests.ConnectionError) as exc:
            elapsed_ms = int((time.monotonic() - started) * 1000)
            last_error = exc
            log.warning(
                "Open-Meteo attempt %d/%d failed (%s) in %dms",
                attempt,
                max_retries,
                type(exc).__name__,
                elapsed_ms,
            )

        if attempt < max_retries:
            sleep_s = base_backoff_s * (2 ** (attempt - 1)) + random.uniform(0.0, 0.35)
            time.sleep(sleep_s)

    assert last_error is not None
    raise last_error


def _classify_alert_rules(obs: dict[str, Any]) -> list[tuple[str, str, str, float, float]]:
    """Return list of (event_type, severity, trigger_metric, trigger_value, threshold_value)."""
    alerts: list[tuple[str, str, str, float, float]] = []

    gust = obs.get("wind_gust_kmh")
    speed = obs.get("wind_speed_kmh")
    wind_val = gust if gust is not None else speed
    wind_metric = "wind_gust_kmh" if gust is not None else "wind_speed_kmh"
    if wind_val is not None:
        if wind_val >= 95:
            alerts.append(("high_wind", "extreme", wind_metric, float(wind_val), 95.0))
        elif wind_val >= 75:
            alerts.append(("high_wind", "severe", wind_metric, float(wind_val), 75.0))
        elif wind_val >= 55:
            alerts.append(("high_wind", "moderate", wind_metric, float(wind_val), 55.0))
        elif wind_val >= 40:
            alerts.append(("high_wind", "minor", wind_metric, float(wind_val), 40.0))

    precip = obs.get("precip_mm")
    if precip is not None:
        if precip >= 50:
            alerts.append(("heavy_rain", "extreme", "precip_mm", float(precip), 50.0))
        elif precip >= 30:
            alerts.append(("heavy_rain", "severe", "precip_mm", float(precip), 30.0))
        elif precip >= 15:
            alerts.append(("heavy_rain", "moderate", "precip_mm", float(precip), 15.0))
        elif precip >= 5:
            alerts.append(("heavy_rain", "minor", "precip_mm", float(precip), 5.0))

    temp = obs.get("temp_c")
    if temp is not None:
        if temp >= 45:
            alerts.append(("extreme_heat", "severe", "temp_c", float(temp), 45.0))
        elif temp >= 42:
            alerts.append(("extreme_heat", "moderate", "temp_c", float(temp), 42.0))
        elif temp >= 38:
            alerts.append(("extreme_heat", "minor", "temp_c", float(temp), 38.0))

    code = obs.get("weather_code")
    if code is not None:
        if code == 99:
            alerts.append(("thunderstorm", "extreme", "weather_code", float(code), 99.0))
        elif code == 96:
            alerts.append(("thunderstorm", "severe", "weather_code", float(code), 96.0))
        elif code == 95:
            alerts.append(("thunderstorm", "moderate", "weather_code", float(code), 95.0))

    pressure = obs.get("pressure_msl_hpa")
    if pressure is not None:
        if pressure <= 985:
            alerts.append(("low_pressure_cyclone_risk", "severe", "pressure_msl_hpa", float(pressure), 985.0))
        elif pressure <= 1000:
            alerts.append(("low_pressure_cyclone_risk", "moderate", "pressure_msl_hpa", float(pressure), 1000.0))

    return alerts


def normalize_observations_and_alerts(
    hubs: list[dict[str, Any]],
    api_results: list[dict[str, Any]],
    ingested_at: datetime | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Convert raw Open-Meteo payloads into schema-validated observation & alert events."""
    ingested_dt = (ingested_at or utc_now()).astimezone(timezone.utc)
    ingested_iso = to_utc_iso(ingested_dt)

    observations: list[dict[str, Any]] = []
    alerts: list[dict[str, Any]] = []

    for hub, payload in zip(hubs, api_results, strict=True):
        current = payload.get("current", {})
        observed_iso = to_utc_iso(current["time"])
        observed_dt = datetime.fromisoformat(observed_iso.replace("Z", "+00:00"))
        expires_iso = to_utc_iso(observed_dt + timedelta(hours=ALERT_TTL_HOURS))

        obs_event: dict[str, Any] = {
            "event_id": deterministic_event_id("wobs", hub["location_id"], observed_iso),
            "schema_version": "1.0",
            "data_origin": "real",
            "source_provider": "open_meteo",
            "location_id": hub["location_id"],
            "hub_name": hub["hub_name"],
            "country": hub["country"],
            "lat": float(hub["lat"]),
            "lon": float(hub["lon"]),
            "observed_at": observed_iso,
            "ingested_at": ingested_iso,
            "temp_c": current.get("temperature_2m"),
            "relative_humidity_pct": current.get("relative_humidity_2m"),
            "wind_speed_kmh": current.get("wind_speed_10m"),
            "wind_gust_kmh": current.get("wind_gusts_10m"),
            "precip_mm": current.get("precipitation"),
            "pressure_msl_hpa": current.get("pressure_msl"),
            "weather_code": int(current["weather_code"]) if current.get("weather_code") is not None else None,
            "severity_hint": "none",
        }

        triggered = _classify_alert_rules(obs_event)
        max_sev = "none"
        for event_type, severity, metric, value, threshold in triggered:
            if SEVERITY_RANK[severity] > SEVERITY_RANK[max_sev]:
                max_sev = severity
            alert_id = deterministic_event_id("walrt", hub["location_id"], event_type, observed_iso)
            alerts.append(
                {
                    "event_id": alert_id,
                    "schema_version": "1.0",
                    "data_origin": "real_derived",
                    "source_provider": "open_meteo_derived",
                    "alert_id": alert_id,
                    "location_id": hub["location_id"],
                    "event_type": event_type,
                    "severity": severity,
                    "headline": f"{severity.upper()} {event_type.replace('_', ' ')} at {hub['city']} ({metric}={value})",
                    "trigger_metric": metric,
                    "trigger_value": value,
                    "threshold_value": threshold,
                    "effective_at": observed_iso,
                    "expires_at": expires_iso,
                    "ingested_at": ingested_iso,
                }
            )

        obs_event["severity_hint"] = max_sev
        observations.append(obs_event)

    return observations, alerts


def main() -> int:
    parser = argparse.ArgumentParser(description="SupplyPulse Open-Meteo real weather collector")
    parser.add_argument("--bootstrap-servers", default="localhost:29092")
    parser.add_argument("--timeout", type=float, default=15.0)
    parser.add_argument("--max-retries", type=int, default=3)
    parser.add_argument("--dry-run", action="store_true", help="Fetch and validate without publishing to Kafka")
    args = parser.parse_args()

    logger = setup_logger("weather_collector")
    hubs = load_hubs()
    registry = SchemaRegistry()

    api_results = fetch_open_meteo_batch(
        hubs=hubs,
        timeout_s=args.timeout,
        max_retries=args.max_retries,
        logger=logger,
    )
    observations, alerts = normalize_observations_and_alerts(hubs, api_results)

    for obs in observations:
        registry.validate("weather.observations", obs)
    for alert in alerts:
        registry.validate("weather.alerts", alert)

    logger.info(
        "Validated %d real observations and %d real_derived alerts",
        len(observations),
        len(alerts),
    )

    if args.dry_run:
        logger.info("Dry-run enabled; skipping Kafka publish.")
        return 0

    publisher = KafkaEventPublisher(args.bootstrap_servers, logger)
    for obs in observations:
        publisher.publish_json("weather.observations", obs["location_id"], obs)
    for alert in alerts:
        publisher.publish_json("weather.alerts", alert["location_id"], alert)

    delivered, failed = publisher.flush()
    logger.info("Kafka publish complete: delivered=%d failed=%d", delivered, failed)
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
