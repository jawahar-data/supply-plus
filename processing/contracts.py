"""Pure-Python Bronze/Silver/DLQ classification, validation, and hub enrichment.

Reuses Phase 2 Draft 2020-12 JSON Schemas as the single source of truth so
producers and Spark consumers never drift out of sync.
"""

from __future__ import annotations

import json
from typing import Any

from jsonschema import ValidationError

from ingestion.common import SchemaRegistry, deterministic_event_id, to_utc_iso
from processing.geo import find_nearest_hub

SOURCE_TOPICS = (
    "weather.observations",
    "weather.alerts",
    "shipments.events",
    "inventory.snapshots",
    "suppliers.events",
    "warehouse.events",
)

TOPIC_TO_SILVER_TABLE: dict[str, str] = {
    "weather.observations": "weather_observations",
    "weather.alerts": "weather_alerts",
    "shipments.events": "shipment_events",
    "inventory.snapshots": "inventory_snapshots",
    "suppliers.events": "supplier_events",
    "warehouse.events": "warehouse_events",
}


def _hub_lookup(hubs: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    return {h["location_id"]: h for h in hubs}


def _safe_origin(value: Any) -> str:
    if value in {"real", "real_derived", "simulated"}:
        return str(value)
    return "unknown"


def _event_date(ts_iso: str) -> str:
    return ts_iso[:10]


def classify_kafka_record(
    *,
    topic: str,
    partition: int,
    offset: int,
    key: str | None,
    raw_bytes: bytes | None,
    kafka_ts_iso: str | None,
    ingested_at_iso: str,
    batch_id: str,
    hubs: list[dict[str, Any]],
    registry: SchemaRegistry,
) -> tuple[dict[str, Any], dict[str, Any] | None, dict[str, Any] | None]:
    """Return (bronze_row, silver_row_or_none, dlq_row_or_none) for one Kafka record."""
    raw_text = "" if raw_bytes is None else raw_bytes.decode("utf-8", errors="replace")
    ingest_date = _event_date(ingested_at_iso)

    def make_dlq(error_type: str, error_message: str, data_origin: str) -> dict[str, Any]:
        dlq_id = deterministic_event_id("dlq", topic, partition, offset)
        return {
            "event_id": dlq_id,
            "schema_version": "1.0",
            "source_topic": topic,
            "kafka_partition": int(partition),
            "kafka_offset": int(offset),
            "data_origin": _safe_origin(data_origin),
            "error_type": error_type,
            "error_message": error_message[:1000],
            "raw_payload": raw_text,
            "failed_at": ingested_at_iso,
        }

    # 1. JSON decode check
    try:
        parsed = json.loads(raw_text)
        if not isinstance(parsed, dict):
            raise ValueError(f"Expected JSON object, got {type(parsed).__name__}")
    except (json.JSONDecodeError, ValueError) as exc:
        bronze_row = {
            "source_topic": topic,
            "kafka_partition": int(partition),
            "kafka_offset": int(offset),
            "event_id": None,
            "kafka_key": key,
            "kafka_ts": kafka_ts_iso,
            "ingested_at": ingested_at_iso,
            "data_origin": "unknown",
            "schema_version": None,
            "is_valid": False,
            "raw_text": raw_text,
            "raw_payload_json": None,
            "batch_id": batch_id,
            "ingest_date": ingest_date,
        }
        return bronze_row, None, make_dlq("json_decode_error", str(exc), "unknown")

    # 2. Strict Draft 2020-12 contract check
    origin_hint = _safe_origin(parsed.get("data_origin"))
    try:
        registry.validate(topic, parsed)
    except ValidationError as exc:
        bronze_row = {
            "source_topic": topic,
            "kafka_partition": int(partition),
            "kafka_offset": int(offset),
            "event_id": str(parsed["event_id"]) if parsed.get("event_id") else None,
            "kafka_key": key,
            "kafka_ts": kafka_ts_iso,
            "ingested_at": ingested_at_iso,
            "data_origin": origin_hint,
            "schema_version": str(parsed["schema_version"]) if parsed.get("schema_version") else None,
            "is_valid": False,
            "raw_text": raw_text,
            "raw_payload_json": json.dumps(parsed, separators=(",", ":")),
            "batch_id": batch_id,
            "ingest_date": ingest_date,
        }
        return bronze_row, None, make_dlq("schema_validation_error", exc.message, origin_hint)

    # 3. Valid Bronze row (preserves original JSON verbatim)
    bronze_row = {
        "source_topic": topic,
        "kafka_partition": int(partition),
        "kafka_offset": int(offset),
        "event_id": str(parsed["event_id"]),
        "kafka_key": key,
        "kafka_ts": kafka_ts_iso,
        "ingested_at": ingested_at_iso,
        "data_origin": str(parsed["data_origin"]),
        "schema_version": str(parsed["schema_version"]),
        "is_valid": True,
        "raw_text": raw_text,
        "raw_payload_json": json.dumps(parsed, separators=(",", ":")),
        "batch_id": batch_id,
        "ingest_date": ingest_date,
    }

    # 4. Cleaned, typed, hub geo-enriched Silver row
    hubs_by_id = _hub_lookup(hubs)
    silver_row = build_silver_row(topic, parsed, hubs, hubs_by_id, ingested_at_iso, batch_id)
    return bronze_row, silver_row, None


def build_silver_row(
    topic: str,
    p: dict[str, Any],
    hubs: list[dict[str, Any]],
    hubs_by_id: dict[str, dict[str, Any]],
    ingested_at_iso: str,
    batch_id: str,
) -> dict[str, Any]:
    """Map a schema-valid event into its typed, hub-enriched Silver dictionary."""
    if topic == "weather.observations":
        obs_iso = to_utc_iso(p["observed_at"])
        return {
            "event_id": p["event_id"],
            "schema_version": p["schema_version"],
            "data_origin": p["data_origin"],
            "source_provider": p["source_provider"],
            "location_id": p["location_id"],
            "hub_name": p["hub_name"],
            "country": p["country"],
            "lat": float(p["lat"]),
            "lon": float(p["lon"]),
            "observed_at": obs_iso,
            "ingested_at": ingested_at_iso,
            "temp_c": float(p["temp_c"]) if p["temp_c"] is not None else None,
            "relative_humidity_pct": (
                float(p["relative_humidity_pct"]) if p.get("relative_humidity_pct") is not None else None
            ),
            "wind_speed_kmh": float(p["wind_speed_kmh"]) if p["wind_speed_kmh"] is not None else None,
            "wind_gust_kmh": float(p["wind_gust_kmh"]) if p["wind_gust_kmh"] is not None else None,
            "precip_mm": float(p["precip_mm"]) if p["precip_mm"] is not None else None,
            "pressure_msl_hpa": (
                float(p["pressure_msl_hpa"]) if p.get("pressure_msl_hpa") is not None else None
            ),
            "weather_code": int(p["weather_code"]) if p["weather_code"] is not None else None,
            "severity_hint": p["severity_hint"],
            "event_date": _event_date(obs_iso),
            "batch_id": batch_id,
        }

    if topic == "weather.alerts":
        hub = hubs_by_id.get(p["location_id"], {})
        eff_iso = to_utc_iso(p["effective_at"])
        return {
            "event_id": p["event_id"],
            "alert_id": p["alert_id"],
            "schema_version": p["schema_version"],
            "data_origin": p["data_origin"],
            "source_provider": p["source_provider"],
            "location_id": p["location_id"],
            "hub_name": hub.get("hub_name"),
            "country": hub.get("country"),
            "hub_lat": float(hub["lat"]) if "lat" in hub else None,
            "hub_lon": float(hub["lon"]) if "lon" in hub else None,
            "event_type": p["event_type"],
            "severity": p["severity"],
            "headline": p["headline"],
            "trigger_metric": p["trigger_metric"],
            "trigger_value": float(p["trigger_value"]),
            "threshold_value": float(p["threshold_value"]),
            "effective_at": eff_iso,
            "expires_at": to_utc_iso(p["expires_at"]),
            "ingested_at": ingested_at_iso,
            "event_date": _event_date(eff_iso),
            "batch_id": batch_id,
        }

    if topic == "shipments.events":
        ev_iso = to_utc_iso(p["event_ts"])
        nearest_id, nearest_name, nearest_dist_km = find_nearest_hub(
            float(p["current_lat"]), float(p["current_lon"]), hubs
        )
        return {
            "event_id": p["event_id"],
            "schema_version": p["schema_version"],
            "data_origin": p["data_origin"],
            "simulation_seed": int(p["simulation_seed"]),
            "scenario": p["scenario"],
            "shipment_id": p["shipment_id"],
            "route_id": p["route_id"],
            "origin_location_id": p["origin_location_id"],
            "dest_location_id": p["dest_location_id"],
            "supplier_id": p["supplier_id"],
            "warehouse_id": p["warehouse_id"],
            "sku_id": p["sku_id"],
            "quantity": int(p["quantity"]),
            "event_type": p["event_type"],
            "carrier": p["carrier"],
            "planned_eta_ts": to_utc_iso(p["planned_eta_ts"]),
            "estimated_eta_ts": to_utc_iso(p["estimated_eta_ts"]),
            "delay_minutes": int(p["delay_minutes"]),
            "current_lat": float(p["current_lat"]),
            "current_lon": float(p["current_lon"]),
            "nearest_location_id": nearest_id,
            "nearest_hub_name": nearest_name,
            "nearest_hub_distance_km": nearest_dist_km,
            "event_ts": ev_iso,
            "ingested_at": ingested_at_iso,
            "event_date": _event_date(ev_iso),
            "batch_id": batch_id,
        }

    if topic == "inventory.snapshots":
        hub = hubs_by_id.get(p["location_id"], {})
        snap_iso = to_utc_iso(p["snapshot_ts"])
        return {
            "event_id": p["event_id"],
            "schema_version": p["schema_version"],
            "data_origin": p["data_origin"],
            "simulation_seed": int(p["simulation_seed"]),
            "scenario": p["scenario"],
            "warehouse_id": p["warehouse_id"],
            "location_id": p["location_id"],
            "hub_name": hub.get("hub_name"),
            "country": hub.get("country"),
            "hub_lat": float(hub["lat"]) if "lat" in hub else None,
            "hub_lon": float(hub["lon"]) if "lon" in hub else None,
            "sku_id": p["sku_id"],
            "on_hand_qty": int(p["on_hand_qty"]),
            "reserved_qty": int(p["reserved_qty"]),
            "available_qty": int(p["available_qty"]),
            "reorder_point": int(p["reorder_point"]),
            "safety_stock": int(p["safety_stock"]),
            "avg_daily_demand": float(p["avg_daily_demand"]),
            "days_of_supply": float(p["days_of_supply"]),
            "snapshot_ts": snap_iso,
            "ingested_at": ingested_at_iso,
            "event_date": _event_date(snap_iso),
            "batch_id": batch_id,
        }

    if topic == "suppliers.events":
        hub = hubs_by_id.get(p["location_id"], {})
        ev_iso = to_utc_iso(p["event_ts"])
        return {
            "event_id": p["event_id"],
            "schema_version": p["schema_version"],
            "data_origin": p["data_origin"],
            "simulation_seed": int(p["simulation_seed"]),
            "scenario": p["scenario"],
            "supplier_id": p["supplier_id"],
            "location_id": p["location_id"],
            "hub_name": hub.get("hub_name"),
            "country": hub.get("country"),
            "hub_lat": float(hub["lat"]) if "lat" in hub else None,
            "hub_lon": float(hub["lon"]) if "lon" in hub else None,
            "specialty": p["specialty"],
            "event_type": p["event_type"],
            "capacity_pct": float(p["capacity_pct"]),
            "expected_delay_hours": int(p["expected_delay_hours"]),
            "status": p["status"],
            "event_ts": ev_iso,
            "ingested_at": ingested_at_iso,
            "event_date": _event_date(ev_iso),
            "batch_id": batch_id,
        }

    if topic == "warehouse.events":
        hub = hubs_by_id.get(p["location_id"], {})
        ev_iso = to_utc_iso(p["event_ts"])
        return {
            "event_id": p["event_id"],
            "schema_version": p["schema_version"],
            "data_origin": p["data_origin"],
            "simulation_seed": int(p["simulation_seed"]),
            "scenario": p["scenario"],
            "warehouse_id": p["warehouse_id"],
            "location_id": p["location_id"],
            "hub_name": hub.get("hub_name"),
            "country": hub.get("country"),
            "hub_lat": float(hub["lat"]) if "lat" in hub else None,
            "hub_lon": float(hub["lon"]) if "lon" in hub else None,
            "event_type": p["event_type"],
            "throughput_pct": float(p["throughput_pct"]),
            "dock_utilization_pct": float(p["dock_utilization_pct"]),
            "status": p["status"],
            "event_ts": ev_iso,
            "ingested_at": ingested_at_iso,
            "event_date": _event_date(ev_iso),
            "batch_id": batch_id,
        }

    raise ValueError(f"Unsupported topic for Silver mapping: '{topic}'")
