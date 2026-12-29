"""Deterministic prescriptive recommendation engine & inter-hub trade rebalancing simulator.

Pure Python/pandas helpers (no DB writes, no fabricated live claims).
Every simulated cost/impact output is explicitly tagged with its provenance.
"""

from __future__ import annotations

import json
import math
from datetime import datetime, timezone
from typing import Any

import pandas as pd

PRIORITY_RANK = {"CRITICAL": 0, "HIGH": 1, "MODERATE": 2, "LOW": 3}

# Simulated unit replacement costs (USD) for automotive electronics categories
SIMULATED_UNIT_COST_USD: dict[str, float] = {
    "semiconductor": 48.0,
    "mcu": 48.0,
    "ic": 48.0,
    "sensor": 26.0,
    "ecu": 185.0,
    "power_module": 92.0,
}

# Simulated freight model parameters (order-of-magnitude demo estimates)
FREIGHT_PARAMS: dict[str, dict[str, float]] = {
    "sea": {"usd_per_unit_per_1000km": 0.42, "base_usd": 450.0, "speed_kmh": 34.0, "port_handling_hrs": 36.0},
    "air": {"usd_per_unit_per_1000km": 2.85, "base_usd": 1400.0, "speed_kmh": 720.0, "port_handling_hrs": 10.0},
}


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance between two coordinates in kilometers."""
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2.0 * r * math.asin(math.sqrt(min(1.0, max(0.0, a))))


def generate_recommendations(
    risk_df: pd.DataFrame | None,
    inv_df: pd.DataFrame | None = None,
    ship_df: pd.DataFrame | None = None,
    wh_df: pd.DataFrame | None = None,
    marine_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Derive prioritized, explainable operational actions from Gold/Silver stats + live marine data."""
    recs: list[dict[str, Any]] = []

    marine_risk_map: dict[str, tuple[str, float | None]] = {}
    if marine_df is not None and not marine_df.empty:
        for _, mrow in marine_df.iterrows():
            marine_risk_map[str(mrow["location_id"])] = (
                str(mrow.get("sea_risk", "N/A")),
                mrow.get("wave_height_m"),
            )

    # 1. Critical supplier escalations & severe weather prep from Gold risk table
    if risk_df is not None and not risk_df.empty:
        for _, r in risk_df.iterrows():
            lid = str(r["location_id"])
            scen = str(r["scenario"])
            if bool(r.get("critical_supplier_escalation", False)):
                recs.append(
                    {
                        "priority": "CRITICAL",
                        "location_id": lid,
                        "scenario": scen,
                        "category": "Supplier Switch",
                        "trigger_metric": f"supplier_score={float(r['supplier_disruption_score']):.1f}, escalation=True",
                        "recommended_action": (
                            f"Activate pre-qualified secondary Tier-1 supplier for {lid} "
                            f"and lock buffer allocation across downstream assembly hubs."
                        ),
                        "expected_impact": "Prevents single-source line stoppage; bypasses composite-score dilution.",
                        "provenance": "PRESCRIPTIVE (on SIMULATED ops)",
                    }
                )
            w_score = float(r.get("weather_severity_score", 0.0) or 0.0)
            m_risk, wave_m = marine_risk_map.get(lid, ("N/A", None))
            if w_score >= 50.0 or m_risk == "HIGH":
                wave_txt = f", live_wave={wave_m}m" if wave_m is not None else ""
                recs.append(
                    {
                        "priority": "HIGH",
                        "location_id": lid,
                        "scenario": scen,
                        "category": "Weather Contingency",
                        "trigger_metric": f"weather_score={w_score:.1f}{wave_txt}",
                        "recommended_action": (
                            f"Pre-stage dock tarps, shift outbound cutoff 12h earlier, and prepare port diversion "
                            f"away from {lid} for high-criticality SKUs."
                        ),
                        "expected_impact": "Cuts weather-induced demurrage & water-damage exposure.",
                        "provenance": "MIXED (REAL wx/marine + SIMULATED ops)",
                    }
                )

    # 2. Inventory safety-stock & reorder recommendations
    if inv_df is not None and not inv_df.empty:
        inv_dedup = inv_df.sort_values("days_of_supply", ascending=True).drop_duplicates(
            subset=["location_id", "sku_id", "scenario"], keep="first"
        )
        for _, row in inv_dedup.iterrows():
            dos = float(row.get("days_of_supply", 999.0) or 999.0)
            below_ss = bool(row.get("is_below_safety_stock", False))
            below_rop = bool(row.get("is_below_reorder_point", False))
            lid = str(row["location_id"])
            sku = str(row["sku_id"])
            scen = str(row["scenario"])
            shortfall = max(int(row.get("reorder_point", 0)) - int(row.get("available_qty", 0)), 0)
            if below_ss or dos < 7.0:
                recs.append(
                    {
                        "priority": "HIGH" if dos >= 3.0 else "CRITICAL",
                        "location_id": lid,
                        "scenario": scen,
                        "category": "Emergency Reorder",
                        "trigger_metric": f"{sku}: dos={dos:.1f}d, safety_stock_breach={below_ss}",
                        "recommended_action": (
                            f"Transfer or expedite ~{max(shortfall, 250)} units of {sku} to {lid} "
                            f"via Inter-Hub Trade Simulator."
                        ),
                        "expected_impact": "Restores buffer above safety stock before assembly stockout.",
                        "provenance": "PRESCRIPTIVE (on SIMULATED inventory)",
                    }
                )
            elif below_rop:
                recs.append(
                    {
                        "priority": "MODERATE",
                        "location_id": lid,
                        "scenario": scen,
                        "category": "Replenishment Order",
                        "trigger_metric": f"{sku}: dos={dos:.1f}d, below_reorder_point=True",
                        "recommended_action": (
                            f"Raise standard replenishment PO for ~{max(shortfall, 150)} units of {sku} to {lid}."
                        ),
                        "expected_impact": "Maintains steady service level without air-freight premium.",
                        "provenance": "PRESCRIPTIVE (on SIMULATED inventory)",
                    }
                )

    # 3. Shipment delay & SLA breach rerouting
    if ship_df is not None and not ship_df.empty:
        bad_ships = ship_df[
            (ship_df["is_sla_breached"].fillna(False)) & (ship_df["delay_minutes"].fillna(0).astype(float) >= 240)
        ]
        for (lid, scen), grp in bad_ships.groupby(["dest_location_id", "scenario"]):
            avg_delay = float(grp["delay_minutes"].astype(float).mean())
            cnt = len(grp)
            recs.append(
                {
                    "priority": "HIGH" if avg_delay >= 480 else "MODERATE",
                    "location_id": str(lid),
                    "scenario": str(scen),
                    "category": "Reroute / Expedite",
                    "trigger_metric": f"{cnt} SLA-breached shipments, avg_delay={avg_delay:.0f}m",
                    "recommended_action": (
                        f"Split critical-SKU loads inbound to {lid}: expedite top urgent orders via air "
                        f"and reroute sea freight via alternate transshipment hub."
                    ),
                    "expected_impact": f"Targets cutting mean inbound delay from {avg_delay / 60:.1f}h toward SLA.",
                    "provenance": "PRESCRIPTIVE (on SIMULATED shipments)",
                }
            )

    # 4. Warehouse dock relief
    if wh_df is not None and not wh_df.empty:
        congested = wh_df[
            (wh_df["dock_utilization_pct"].fillna(0).astype(float) >= 85.0)
            | (wh_df["throughput_pct"].fillna(100).astype(float) <= 70.0)
        ]
        for (lid, scen), grp in congested.groupby(["location_id", "scenario"]):
            max_dock = float(grp["dock_utilization_pct"].astype(float).max())
            min_tput = float(grp["throughput_pct"].astype(float).min())
            recs.append(
                {
                    "priority": "HIGH" if min_tput <= 55.0 or max_dock >= 92.0 else "MODERATE",
                    "location_id": str(lid),
                    "scenario": str(scen),
                    "category": "Warehouse Load-Shed",
                    "trigger_metric": f"max_dock={max_dock:.0f}%, min_throughput={min_tput:.0f}%",
                    "recommended_action": (
                        f"Extend shift window, add cross-dock overflow staging, and divert non-urgent "
                        f"receiving slots away from {lid} for 48 hours."
                    ),
                    "expected_impact": "Relieves gate queue and recovers inbound unloading throughput.",
                    "provenance": "PRESCRIPTIVE (on SIMULATED warehouse)",
                }
            )

    if not recs:
        return pd.DataFrame(
            columns=[
                "priority",
                "location_id",
                "scenario",
                "category",
                "trigger_metric",
                "recommended_action",
                "expected_impact",
                "provenance",
            ]
        )

    out = pd.DataFrame(recs)
    out["_rank"] = out["priority"].map(lambda p: PRIORITY_RANK.get(p, 9))
    out = out.sort_values(["_rank", "location_id", "category"]).drop(columns=["_rank"]).reset_index(drop=True)
    return out


def estimate_unit_cost_usd(product_category: str | None) -> float:
    cat = (product_category or "").strip().lower()
    for key, val in SIMULATED_UNIT_COST_USD.items():
        if key in cat:
            return val
    return 65.0


def simulate_hub_transfer(
    *,
    sku_id: str,
    product_category: str,
    source_hub: dict[str, Any],
    dest_hub: dict[str, Any],
    quantity: int,
    mode: str,
    src_days_of_supply: float | None = None,
    dest_days_of_supply: float | None = None,
    src_available_qty: int | None = None,
    dest_available_qty: int | None = None,
    dest_risk_score: float | None = None,
    fx_rates: dict[str, float] | None = None,
) -> dict[str, Any]:
    """Compute a deterministic inter-hub transfer / trade rebalancing quote."""
    if source_hub["location_id"] == dest_hub["location_id"]:
        raise ValueError("Source and destination hubs must be different.")
    if quantity <= 0:
        raise ValueError("Transfer quantity must be greater than zero.")
    mode_norm = mode.strip().lower()
    if mode_norm not in FREIGHT_PARAMS:
        raise ValueError(f"Unsupported transport mode '{mode}'. Choose 'sea' or 'air'.")

    dist_km = haversine_km(
        float(source_hub["lat"]), float(source_hub["lon"]),
        float(dest_hub["lat"]), float(dest_hub["lon"]),
    )
    params = FREIGHT_PARAMS[mode_norm]
    eta_hours = round((dist_km / params["speed_kmh"]) + params["port_handling_hrs"], 1)
    freight_usd = round(params["base_usd"] + (quantity * (dist_km / 1000.0) * params["usd_per_unit_per_1000km"]), 2)
    unit_usd = estimate_unit_cost_usd(product_category)
    goods_value_usd = round(quantity * unit_usd, 2)
    total_usd = round(goods_value_usd + freight_usd, 2)

    dest_ccy = str(dest_hub.get("currency", "USD"))
    fx_rate = None
    total_local = None
    if dest_ccy == "USD":
        fx_rate = 1.0
        total_local = total_usd
    elif fx_rates and dest_ccy in fx_rates:
        fx_rate = float(fx_rates[dest_ccy])
        total_local = round(total_usd * fx_rate, 2)

    # Estimate daily burn from available qty & DoS when available
    dest_dos_after = None
    if dest_days_of_supply is not None and dest_available_qty is not None and dest_available_qty > 0 and dest_days_of_supply > 0:
        daily_burn = dest_available_qty / dest_days_of_supply
        dest_dos_after = round(dest_days_of_supply + (quantity / max(daily_burn, 1.0)), 1)

    src_dos_after = None
    if src_days_of_supply is not None and src_available_qty is not None and src_available_qty > 0 and src_days_of_supply > 0:
        daily_burn = src_available_qty / src_days_of_supply
        remaining = max(0, src_available_qty - quantity)
        src_dos_after = round(remaining / max(daily_burn, 1.0), 1)

    est_risk_drop = None
    if dest_risk_score is not None:
        gain_ratio = min(1.0, quantity / 500.0)
        mode_bonus = 1.15 if mode_norm == "air" else 0.85
        est_risk_drop = round(min(float(dest_risk_score) * 0.35, 14.0 * gain_ratio * mode_bonus), 1)

    return {
        "order_id": f"TRD-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}-{source_hub['location_id'][-3:]}{dest_hub['location_id'][-3:]}",
        "created_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
        "sku_id": sku_id,
        "product_category": product_category or "component",
        "source_hub": source_hub["location_id"],
        "source_city": source_hub["city"],
        "dest_hub": dest_hub["location_id"],
        "dest_city": dest_hub["city"],
        "quantity": int(quantity),
        "mode": mode_norm,
        "distance_km": round(dist_km, 1),
        "eta_hours": eta_hours,
        "eta_days": round(eta_hours / 24.0, 1),
        "unit_cost_usd_sim": unit_usd,
        "goods_value_usd_sim": goods_value_usd,
        "freight_cost_usd_sim": freight_usd,
        "total_landed_usd_sim": total_usd,
        "dest_currency": dest_ccy,
        "fx_rate_real": fx_rate,
        "total_landed_local": total_local,
        "src_dos_before": round(src_days_of_supply, 1) if src_days_of_supply is not None else None,
        "src_dos_after": src_dos_after,
        "dest_dos_before": round(dest_days_of_supply, 1) if dest_days_of_supply is not None else None,
        "dest_dos_after": dest_dos_after,
        "est_dest_risk_reduction_sim": est_risk_drop,
        "provenance": "SIMULATED trade plan + REAL FX rate" if fx_rate is not None else "SIMULATED trade plan (FX unavailable)",
    }


REQUIRED_ORDER_KEYS = {"order_id", "sku_id", "source_hub", "dest_hub", "quantity", "mode"}


def serialize_trade_orders(orders: list[dict[str, Any]]) -> str:
    payload = {
        "schema": "supplypulse.trade_orders.v1",
        "exported_at": datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
        "provenance": "simulated_rebalancing_plan",
        "orders": orders,
    }
    return json.dumps(payload, indent=2)


def parse_trade_orders_json(raw_text: str) -> list[dict[str, Any]]:
    """Validate and load a previously exported SupplyPulse trade-order JSON file."""
    data = json.loads(raw_text)
    if isinstance(data, dict):
        if data.get("schema") and data["schema"] != "supplypulse.trade_orders.v1":
            raise ValueError(f"Unsupported trade-order schema: {data['schema']}")
        orders = data.get("orders")
    elif isinstance(data, list):
        orders = data
    else:
        raise ValueError("JSON must be an object containing an 'orders' list or a JSON list of orders.")

    if not isinstance(orders, list):
        raise ValueError("'orders' field must be a list.")

    cleaned: list[dict[str, Any]] = []
    for idx, item in enumerate(orders):
        if not isinstance(item, dict):
            raise ValueError(f"Order #{idx + 1} is not a JSON object.")
        missing = sorted(REQUIRED_ORDER_KEYS - set(item.keys()))
        if missing:
            raise ValueError(f"Order #{idx + 1} missing required fields: {missing}")
        if int(item["quantity"]) <= 0:
            raise ValueError(f"Order #{idx + 1} quantity must be positive.")
        if item["source_hub"] == item["dest_hub"]:
            raise ValueError(f"Order #{idx + 1} source_hub and dest_hub must differ.")
        if str(item["mode"]).lower() not in FREIGHT_PARAMS:
            raise ValueError(f"Order #{idx + 1} mode must be 'sea' or 'air'.")
        cleaned.append(item)
    return cleaned
