"""Great Expectations 1.x expectation suites for SupplyPulse Bronze & Silver tables.

Every expectation carries explicit `meta={"severity": "blocking" | "warning"}` so
blocking contract failures can be distinguished from non-blocking operational warnings.
Reference sets (hubs, suppliers, warehouses, SKUs) load directly from Phase 2 configs.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

import great_expectations as gx
import great_expectations.expectations as gxe

from ingestion.common import load_hubs, load_master_seed


@dataclass(frozen=True)
class SuiteSpec:
    suite_name: str
    layer: str  # "bronze" | "silver"
    table_name: str
    allow_empty: bool
    builder: Callable[[gx.ExpectationSuite], None]


def _refs() -> dict[str, list[str]]:
    hubs = load_hubs()
    seed = load_master_seed()
    return {
        "locations": sorted(h["location_id"] for h in hubs),
        "suppliers": sorted(s["supplier_id"] for s in seed["suppliers"]),
        "warehouses": sorted(w["warehouse_id"] for w in seed["warehouses"]),
        "skus": sorted(p["sku_id"] for p in seed["products"]),
    }


def _add(suite: gx.ExpectationSuite, expectation: Any, severity: str = "blocking", note: str = "") -> None:
    if severity not in {"blocking", "warning"}:
        raise ValueError(f"Invalid severity '{severity}'")
    meta = {"severity": severity}
    if note:
        meta["note"] = note
    expectation.meta = meta
    suite.add_expectation(expectation)


def _add_required_columns(suite: gx.ExpectationSuite, cols: list[str]) -> None:
    for col in cols:
        _add(suite, gxe.ExpectColumnToExist(column=col), "blocking", "Required schema column")


def _build_bronze_raw_events(suite: gx.ExpectationSuite) -> None:
    _add_required_columns(
        suite,
        [
            "source_topic",
            "kafka_partition",
            "kafka_offset",
            "ingested_at",
            "data_origin",
            "is_valid",
            "raw_text",
            "batch_id",
            "ingest_date",
        ],
    )
    _add(suite, gxe.ExpectTableRowCountToBeBetween(min_value=1), "blocking", "Bronze must not be empty")
    for col in ["source_topic", "kafka_partition", "kafka_offset", "ingested_at", "data_origin", "is_valid", "raw_text", "batch_id"]:
        _add(suite, gxe.ExpectColumnValuesToNotBeNull(column=col), "blocking")
    _add(
        suite,
        gxe.ExpectColumnValuesToBeInSet(
            column="data_origin",
            value_set=["real", "real_derived", "simulated", "unknown"],
        ),
        "blocking",
        "Strict provenance vocabulary",
    )
    _add(
        suite,
        gxe.ExpectColumnValuesToBeBetween(column="kafka_partition", min_value=0, max_value=100),
        "blocking",
    )
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="kafka_offset", min_value=0), "blocking")
    _add(
        suite,
        gxe.ExpectColumnValuesToBeInSet(column="is_valid", value_set=[True]),
        "warning",
        "Non-blocking: Bronze preserves malformed DLQ records verbatim",
    )


def _build_silver_weather_observations(suite: gx.ExpectationSuite) -> None:
    refs = _refs()
    _add_required_columns(
        suite,
        [
            "event_id",
            "data_origin",
            "source_provider",
            "location_id",
            "lat",
            "lon",
            "observed_at",
            "ingested_at",
            "temp_c",
            "wind_speed_kmh",
            "precip_mm",
            "severity_hint",
        ],
    )
    _add(suite, gxe.ExpectTableRowCountToBeBetween(min_value=1), "blocking")
    for col in ["event_id", "data_origin", "location_id", "lat", "lon", "observed_at", "ingested_at", "severity_hint"]:
        _add(suite, gxe.ExpectColumnValuesToNotBeNull(column=col), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeUnique(column="event_id"), "blocking", "Primary key uniqueness")
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="data_origin", value_set=["real"]), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="source_provider", value_set=["open_meteo"]), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="location_id", value_set=refs["locations"]), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="lat", min_value=-90, max_value=90), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="lon", min_value=-180, max_value=180), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="temp_c", min_value=-60, max_value=65), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="temp_c", min_value=-10, max_value=50), "warning", "APAC ambient temperature advisory band")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="relative_humidity_pct", min_value=0, max_value=100), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="wind_speed_kmh", min_value=0, max_value=400), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="wind_gust_kmh", min_value=0, max_value=500), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="precip_mm", min_value=0, max_value=1000), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="pressure_msl_hpa", min_value=850, max_value=1100), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="weather_code", min_value=0, max_value=99), "blocking")
    _add(
        suite,
        gxe.ExpectColumnValuesToBeInSet(
            column="severity_hint", value_set=["none", "minor", "moderate", "severe", "extreme"]
        ),
        "blocking",
    )


def _build_silver_weather_alerts(suite: gx.ExpectationSuite) -> None:
    refs = _refs()
    _add_required_columns(
        suite,
        [
            "event_id",
            "alert_id",
            "data_origin",
            "location_id",
            "event_type",
            "severity",
            "effective_at",
            "expires_at",
            "ingested_at",
        ],
    )
    _add(
        suite,
        gxe.ExpectTableRowCountToBeBetween(min_value=1),
        "warning",
        "Non-blocking: calm real weather produces 0 alerts",
    )
    for col in ["event_id", "alert_id", "data_origin", "location_id", "event_type", "severity", "effective_at", "expires_at"]:
        _add(suite, gxe.ExpectColumnValuesToNotBeNull(column=col), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeUnique(column="event_id"), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="data_origin", value_set=["real_derived"]), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="location_id", value_set=refs["locations"]), "blocking")
    _add(
        suite,
        gxe.ExpectColumnValuesToBeInSet(
            column="event_type",
            value_set=["high_wind", "heavy_rain", "extreme_heat", "thunderstorm", "low_pressure_cyclone_risk"],
        ),
        "blocking",
    )
    _add(
        suite,
        gxe.ExpectColumnValuesToBeInSet(column="severity", value_set=["minor", "moderate", "severe", "extreme"]),
        "blocking",
    )


def _build_silver_shipment_events(suite: gx.ExpectationSuite) -> None:
    refs = _refs()
    _add_required_columns(
        suite,
        [
            "event_id",
            "data_origin",
            "shipment_id",
            "origin_location_id",
            "dest_location_id",
            "supplier_id",
            "warehouse_id",
            "sku_id",
            "quantity",
            "event_type",
            "delay_minutes",
            "current_lat",
            "current_lon",
            "nearest_location_id",
            "nearest_hub_distance_km",
            "planned_eta_ts",
            "estimated_eta_ts",
            "event_ts",
        ],
    )
    _add(suite, gxe.ExpectTableRowCountToBeBetween(min_value=1), "blocking")
    for col in [
        "event_id",
        "data_origin",
        "shipment_id",
        "origin_location_id",
        "dest_location_id",
        "supplier_id",
        "warehouse_id",
        "sku_id",
        "quantity",
        "event_type",
        "current_lat",
        "current_lon",
        "nearest_location_id",
        "nearest_hub_distance_km",
        "event_ts",
    ]:
        _add(suite, gxe.ExpectColumnValuesToNotBeNull(column=col), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeUnique(column="event_id"), "blocking", "Primary key uniqueness")
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="data_origin", value_set=["simulated"]), "blocking")
    _add(
        suite,
        gxe.ExpectColumnValuesToBeInSet(
            column="event_type",
            value_set=["created", "dispatched", "in_transit", "delayed", "customs_hold", "delivered", "cancelled"],
        ),
        "blocking",
    )
    _add(
        suite,
        gxe.ExpectColumnValuesToBeInSet(
            column="scenario",
            value_set=["normal", "port_storm", "supplier_halt", "warehouse_congestion"],
        ),
        "blocking",
    )
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="quantity", min_value=1, max_value=100000), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="current_lat", min_value=-90, max_value=90), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="current_lon", min_value=-180, max_value=180), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="nearest_hub_distance_km", min_value=0, max_value=15000), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="delay_minutes", min_value=-120, max_value=4320), "warning", "Advisory bound for extreme simulated delays")
    # Referential integrity against Phase 2 hubs & automotive electronics master seed
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="origin_location_id", value_set=refs["locations"]), "blocking", "FK -> hubs.json")
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="dest_location_id", value_set=refs["locations"]), "blocking", "FK -> hubs.json")
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="nearest_location_id", value_set=refs["locations"]), "blocking", "FK -> hubs.json")
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="supplier_id", value_set=refs["suppliers"]), "blocking", "FK -> master_seed.suppliers")
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="warehouse_id", value_set=refs["warehouses"]), "blocking", "FK -> master_seed.warehouses")
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="sku_id", value_set=refs["skus"]), "blocking", "FK -> master_seed.products")


def _build_silver_inventory_snapshots(suite: gx.ExpectationSuite) -> None:
    refs = _refs()
    _add_required_columns(
        suite,
        [
            "event_id",
            "data_origin",
            "warehouse_id",
            "location_id",
            "sku_id",
            "on_hand_qty",
            "reserved_qty",
            "available_qty",
            "avg_daily_demand",
            "days_of_supply",
            "snapshot_ts",
        ],
    )
    _add(suite, gxe.ExpectTableRowCountToBeBetween(min_value=1), "blocking")
    for col in ["event_id", "data_origin", "warehouse_id", "location_id", "sku_id", "on_hand_qty", "reserved_qty", "available_qty", "snapshot_ts"]:
        _add(suite, gxe.ExpectColumnValuesToNotBeNull(column=col), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeUnique(column="event_id"), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="data_origin", value_set=["simulated"]), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="warehouse_id", value_set=refs["warehouses"]), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="location_id", value_set=refs["locations"]), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="sku_id", value_set=refs["skus"]), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="on_hand_qty", min_value=0), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="reserved_qty", min_value=0), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="available_qty", min_value=0), "warning", "Non-blocking: allows backorder investigation")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="avg_daily_demand", min_value=0.01), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="days_of_supply", min_value=0), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="hub_lat", min_value=-90, max_value=90), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="hub_lon", min_value=-180, max_value=180), "blocking")


def _build_silver_supplier_events(suite: gx.ExpectationSuite) -> None:
    refs = _refs()
    _add_required_columns(
        suite,
        ["event_id", "data_origin", "supplier_id", "location_id", "specialty", "event_type", "capacity_pct", "expected_delay_hours", "status", "event_ts"],
    )
    _add(suite, gxe.ExpectTableRowCountToBeBetween(min_value=1), "blocking")
    for col in ["event_id", "data_origin", "supplier_id", "location_id", "event_type", "capacity_pct", "status", "event_ts"]:
        _add(suite, gxe.ExpectColumnValuesToNotBeNull(column=col), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeUnique(column="event_id"), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="data_origin", value_set=["simulated"]), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="supplier_id", value_set=refs["suppliers"]), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="location_id", value_set=refs["locations"]), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="specialty", value_set=["semiconductors", "sensors", "ecus"]), "blocking")
    _add(
        suite,
        gxe.ExpectColumnValuesToBeInSet(
            column="event_type", value_set=["normal", "capacity_change", "production_delay", "quality_hold", "recovery"]
        ),
        "blocking",
    )
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="status", value_set=["healthy", "degraded", "halted"]), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="capacity_pct", min_value=0, max_value=120), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="expected_delay_hours", min_value=0, max_value=2160), "blocking")


def _build_silver_warehouse_events(suite: gx.ExpectationSuite) -> None:
    refs = _refs()
    _add_required_columns(
        suite,
        ["event_id", "data_origin", "warehouse_id", "location_id", "event_type", "throughput_pct", "dock_utilization_pct", "status", "event_ts"],
    )
    _add(suite, gxe.ExpectTableRowCountToBeBetween(min_value=1), "blocking")
    for col in ["event_id", "data_origin", "warehouse_id", "location_id", "event_type", "throughput_pct", "dock_utilization_pct", "status", "event_ts"]:
        _add(suite, gxe.ExpectColumnValuesToNotBeNull(column=col), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeUnique(column="event_id"), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="data_origin", value_set=["simulated"]), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="warehouse_id", value_set=refs["warehouses"]), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="location_id", value_set=refs["locations"]), "blocking")
    _add(
        suite,
        gxe.ExpectColumnValuesToBeInSet(
            column="event_type", value_set=["normal", "dock_congestion", "labor_shortage", "equipment_outage", "power_outage"]
        ),
        "blocking",
    )
    _add(suite, gxe.ExpectColumnValuesToBeInSet(column="status", value_set=["healthy", "congested", "disrupted"]), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="throughput_pct", min_value=0, max_value=120), "blocking")
    _add(suite, gxe.ExpectColumnValuesToBeBetween(column="dock_utilization_pct", min_value=0, max_value=100), "blocking")


def get_suite_specs() -> list[SuiteSpec]:
    return [
        SuiteSpec("bronze_raw_events_suite", "bronze", "raw_events", False, _build_bronze_raw_events),
        SuiteSpec("silver_weather_observations_suite", "silver", "weather_observations", False, _build_silver_weather_observations),
        SuiteSpec("silver_weather_alerts_suite", "silver", "weather_alerts", True, _build_silver_weather_alerts),
        SuiteSpec("silver_shipment_events_suite", "silver", "shipment_events", False, _build_silver_shipment_events),
        SuiteSpec("silver_inventory_snapshots_suite", "silver", "inventory_snapshots", False, _build_silver_inventory_snapshots),
        SuiteSpec("silver_supplier_events_suite", "silver", "supplier_events", False, _build_silver_supplier_events),
        SuiteSpec("silver_warehouse_events_suite", "silver", "warehouse_events", False, _build_silver_warehouse_events),
    ]
