"""Deterministic simulator for automotive electronics supply chain events.

All events carry `data_origin = "simulated"` and `simulation_seed` so simulated
operational data is never confused with real Open-Meteo weather observations.

Supports four reproducible scenarios:
  - normal
  - port_storm            (disrupts Chennai/Visakhapatnam/Singapore sea lanes & buffer WH)
  - supplier_halt         (halts Tokyo semiconductor supplier & degrades Osaka sensors)
  - warehouse_congestion  (congests Bengaluru & Chennai assembly/buffer warehouses)

Includes `--inject-bad-events N` to intentionally send malformed payloads for
testing Phase 3 dead-letter queue (DLQ) handling.
"""

from __future__ import annotations

import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from typing import Any

from ingestion.common import (
    KafkaEventPublisher,
    SchemaRegistry,
    deterministic_event_id,
    load_hubs,
    load_master_seed,
    setup_logger,
    to_utc_iso,
    utc_now,
)

SCENARIOS = ("normal", "port_storm", "supplier_halt", "warehouse_congestion")
CARRIERS = ("NipponSea Line", "BayOfBengal Freight", "AeroChip Cargo", "Deccan RoadLink", "Straits Express")


def _interpolate_coords(
    origin: dict[str, Any],
    dest: dict[str, Any],
    progress: float,
) -> tuple[float, float]:
    lat = round(origin["lat"] + (dest["lat"] - origin["lat"]) * progress, 4)
    lon = round(origin["lon"] + (dest["lon"] - origin["lon"]) * progress, 4)
    return lat, lon


def generate_simulated_batch(
    seed: int = 42,
    scenario: str = "normal",
    shipments_count: int = 24,
    base_ts: datetime | None = None,
) -> dict[str, list[tuple[str, dict[str, Any]]]]:
    """Deterministically generate a batch of schema-valid simulated events keyed by Kafka topic."""
    if scenario not in SCENARIOS:
        raise ValueError(f"Unsupported scenario '{scenario}'. Choose from {SCENARIOS}")

    rng = random.Random(seed)
    ts = (base_ts or utc_now()).astimezone(timezone.utc).replace(microsecond=0)
    ts_iso = to_utc_iso(ts)

    hubs_by_id = {h["location_id"]: h for h in load_hubs()}
    master = load_master_seed()
    suppliers = master["suppliers"]
    warehouses = master["warehouses"]
    products = master["products"]
    routes = master["routes"]

    batch: dict[str, list[tuple[str, dict[str, Any]]]] = {
        "shipments.events": [],
        "inventory.snapshots": [],
        "suppliers.events": [],
        "warehouse.events": [],
    }

    # --- 1. Suppliers Events (semiconductors, sensors, ECUs) ---
    for sup in suppliers:
        sid = sup["supplier_id"]
        capacity = round(rng.uniform(92.0, 102.0), 1)
        delay_h = 0
        event_type = "normal"
        status = "healthy"

        if scenario == "supplier_halt" and sid == "SUP-TYO-01":
            capacity = round(rng.uniform(0.0, 10.0), 1)
            delay_h = rng.randint(120, 240)
            event_type = "quality_hold"
            status = "halted"
        elif scenario == "supplier_halt" and sid == "SUP-OSA-01":
            capacity = round(rng.uniform(35.0, 55.0), 1)
            delay_h = rng.randint(48, 96)
            event_type = "production_delay"
            status = "degraded"
        elif scenario == "port_storm" and sup["location_id"] in {"HUB-MAA", "HUB-SIN"}:
            capacity = round(rng.uniform(70.0, 88.0), 1)
            delay_h = rng.randint(12, 36)
            event_type = "capacity_change"
            status = "degraded"

        payload = {
            "event_id": deterministic_event_id("sup", seed, scenario, sid, ts_iso),
            "schema_version": "1.0",
            "data_origin": "simulated",
            "simulation_seed": seed,
            "scenario": scenario,
            "supplier_id": sid,
            "location_id": sup["location_id"],
            "specialty": sup["specialty"],
            "event_type": event_type,
            "capacity_pct": capacity,
            "expected_delay_hours": delay_h,
            "status": status,
            "event_ts": ts_iso,
        }
        batch["suppliers.events"].append((sid, payload))

    # --- 2. Warehouse Events ---
    for wh in warehouses:
        wid = wh["warehouse_id"]
        throughput = round(rng.uniform(88.0, 100.0), 1)
        dock_util = round(rng.uniform(52.0, 78.0), 1)
        event_type = "normal"
        status = "healthy"

        if scenario == "warehouse_congestion" and wid in {"WH-BLR-01", "WH-MAA-01"}:
            throughput = round(rng.uniform(28.0, 52.0), 1)
            dock_util = round(rng.uniform(92.0, 100.0), 1)
            event_type = "dock_congestion" if wid == "WH-BLR-01" else "equipment_outage"
            status = "disrupted"
        elif scenario == "port_storm" and wid in {"WH-MAA-01", "WH-SIN-01"}:
            throughput = round(rng.uniform(40.0, 65.0), 1)
            dock_util = round(rng.uniform(84.0, 96.0), 1)
            event_type = "power_outage" if wid == "WH-MAA-01" else "dock_congestion"
            status = "congested"

        payload = {
            "event_id": deterministic_event_id("wh", seed, scenario, wid, ts_iso),
            "schema_version": "1.0",
            "data_origin": "simulated",
            "simulation_seed": seed,
            "scenario": scenario,
            "warehouse_id": wid,
            "location_id": wh["location_id"],
            "event_type": event_type,
            "throughput_pct": throughput,
            "dock_utilization_pct": dock_util,
            "status": status,
            "event_ts": ts_iso,
        }
        batch["warehouse.events"].append((wid, payload))

    # --- 3. Inventory Snapshots (warehouse x SKU) ---
    for wh in warehouses:
        wid = wh["warehouse_id"]
        for sku in products:
            demand = float(sku["avg_daily_demand"])
            if scenario == "supplier_halt" and sku["category"] in {"semiconductor", "sensor"}:
                days_factor = rng.uniform(1.2, 4.0)
            elif scenario == "port_storm" and wid in {"WH-MAA-01", "WH-BLR-01"}:
                days_factor = rng.uniform(2.5, 6.0)
            elif scenario == "warehouse_congestion" and wid in {"WH-BLR-01", "WH-MAA-01"}:
                days_factor = rng.uniform(3.0, 7.5)
            else:
                days_factor = rng.uniform(8.0, 22.0)

            on_hand = max(0, int(round(demand * days_factor)))
            reserved = int(round(on_hand * rng.uniform(0.15, 0.35)))
            available = on_hand - reserved
            days_of_supply = round(max(0.0, available / demand), 2)
            safety_stock = int(round(demand * 4))
            reorder_point = int(round(demand * 9))

            key = f"{wid}:{sku['sku_id']}"
            payload = {
                "event_id": deterministic_event_id("inv", seed, scenario, key, ts_iso),
                "schema_version": "1.0",
                "data_origin": "simulated",
                "simulation_seed": seed,
                "scenario": scenario,
                "warehouse_id": wid,
                "location_id": wh["location_id"],
                "sku_id": sku["sku_id"],
                "on_hand_qty": on_hand,
                "reserved_qty": reserved,
                "available_qty": available,
                "reorder_point": reorder_point,
                "safety_stock": safety_stock,
                "avg_daily_demand": demand,
                "days_of_supply": days_of_supply,
                "snapshot_ts": ts_iso,
            }
            batch["inventory.snapshots"].append((key, payload))

    # --- 4. Shipment Lifecycle Events ---
    for i in range(1, shipments_count + 1):
        route = routes[(i - 1) % len(routes)]
        sku = products[(i - 1) % len(products)]
        sup = suppliers[(i - 1) % len(suppliers)]
        wh = warehouses[(i - 1) % len(warehouses)]
        origin = hubs_by_id[route["origin_location_id"]]
        dest = hubs_by_id[route["dest_location_id"]]
        shipment_id = f"SHP-{seed % 100:02d}{i:04d}"

        planned_eta = ts + timedelta(hours=int(route["planned_transit_hours"] * rng.uniform(0.2, 0.9)))
        delay_minutes = rng.randint(-60, 120)
        event_type = rng.choice(["dispatched", "in_transit", "in_transit", "delivered"])

        storm_hubs = {"HUB-MAA", "HUB-VTZ", "HUB-SIN"}
        if scenario == "port_storm" and (
            route["origin_location_id"] in storm_hubs or route["dest_location_id"] in storm_hubs
        ):
            delay_minutes = rng.randint(360, 2160)
            event_type = rng.choice(["delayed", "customs_hold"])
        elif scenario == "supplier_halt" and sku["category"] == "semiconductor":
            delay_minutes = rng.randint(720, 4320)
            event_type = "delayed"
        elif scenario == "warehouse_congestion" and wh["warehouse_id"] in {"WH-BLR-01", "WH-MAA-01"}:
            delay_minutes = rng.randint(180, 960)
            event_type = "delayed"

        estimated_eta = planned_eta + timedelta(minutes=delay_minutes)
        progress = 1.0 if event_type == "delivered" else round(rng.uniform(0.1, 0.9), 2)
        cur_lat, cur_lon = _interpolate_coords(origin, dest, progress)

        payload = {
            "event_id": deterministic_event_id("shp", seed, scenario, shipment_id, event_type, ts_iso),
            "schema_version": "1.0",
            "data_origin": "simulated",
            "simulation_seed": seed,
            "scenario": scenario,
            "shipment_id": shipment_id,
            "route_id": route["route_id"],
            "origin_location_id": route["origin_location_id"],
            "dest_location_id": route["dest_location_id"],
            "supplier_id": sup["supplier_id"],
            "warehouse_id": wh["warehouse_id"],
            "sku_id": sku["sku_id"],
            "quantity": rng.randint(50, 2400),
            "event_type": event_type,
            "carrier": rng.choice(CARRIERS),
            "planned_eta_ts": to_utc_iso(planned_eta),
            "estimated_eta_ts": to_utc_iso(estimated_eta),
            "delay_minutes": delay_minutes,
            "current_lat": cur_lat,
            "current_lon": cur_lon,
            "event_ts": ts_iso,
        }
        batch["shipments.events"].append((shipment_id, payload))

    return batch


def build_invalid_payloads(count: int, seed: int) -> list[tuple[str, str, str]]:
    """Return intentionally malformed payloads for future Phase 3 DLQ testing."""
    ts_iso = to_utc_iso(utc_now())
    templates = [
        ("shipments.events", f"BAD-JSON-{seed}", "{not valid json ::: broken"),
        (
            "shipments.events",
            f"BAD-SCHEMA-{seed}",
            json.dumps(
                {
                    "event_id": f"bad-qty-{seed}",
                    "schema_version": "1.0",
                    "data_origin": "simulated",
                    "shipment_id": "INVALID-ID",
                    "quantity": -50,
                    "event_ts": ts_iso,
                }
            ),
        ),
        (
            "inventory.snapshots",
            f"BAD-ORIGIN-{seed}",
            json.dumps(
                {
                    "event_id": f"bad-origin-{seed}",
                    "schema_version": "1.0",
                    "data_origin": "real",
                    "warehouse_id": "WH-MAA-01",
                    "sku_id": "SEMI-MCU-32",
                    "on_hand_qty": 100,
                    "snapshot_ts": ts_iso,
                }
            ),
        ),
    ]
    return [templates[i % len(templates)] for i in range(count)]


def main() -> int:
    parser = argparse.ArgumentParser(description="SupplyPulse automotive electronics event simulator")
    parser.add_argument("--bootstrap-servers", default="localhost:29092")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--scenario", choices=SCENARIOS, default="normal")
    parser.add_argument("--shipments", type=int, default=24)
    parser.add_argument(
        "--inject-bad-events",
        type=int,
        default=0,
        help="Intentionally inject N invalid payloads for future DLQ testing",
    )
    parser.add_argument("--dry-run", action="store_true", help="Generate and validate without publishing")
    args = parser.parse_args()

    logger = setup_logger("event_simulator")
    registry = SchemaRegistry()
    batch = generate_simulated_batch(
        seed=args.seed,
        scenario=args.scenario,
        shipments_count=args.shipments,
    )

    total_valid = 0
    for topic, events in batch.items():
        for _, payload in events:
            registry.validate(topic, payload)
            total_valid += 1

    logger.info(
        "Validated %d simulated events (seed=%d scenario=%s)",
        total_valid,
        args.seed,
        args.scenario,
    )

    if args.dry_run:
        if args.inject_bad_events > 0:
            logger.info("[INTENTIONAL-BAD-EVENT] Dry-run skipped %d bad payloads", args.inject_bad_events)
        return 0

    publisher = KafkaEventPublisher(args.bootstrap_servers, logger)
    for topic, events in batch.items():
        for key, payload in events:
            publisher.publish_json(topic, key, payload)

    if args.inject_bad_events > 0:
        for topic, key, raw in build_invalid_payloads(args.inject_bad_events, args.seed):
            logger.warning("[INTENTIONAL-BAD-EVENT] Injecting invalid payload to %s (key=%s)", topic, key)
            publisher.publish_raw(topic, key, raw)

    delivered, failed = publisher.flush()
    logger.info("Kafka publish complete: delivered=%d failed=%d", delivered, failed)
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
