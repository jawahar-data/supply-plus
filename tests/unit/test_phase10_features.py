"""Unit tests for Phase 10 prescriptive recommendations, trade simulator, live APIs & reports."""

from __future__ import annotations

import json
import sys
import types
from pathlib import Path
from unittest.mock import patch

import pytest

APP_DIR = Path(__file__).resolve().parents[2] / "dashboard" / "streamlit_app"
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))


def test_phase10_modules_syntax_and_imports() -> None:
    pd = pytest.importorskip("pandas")
    from components.analytics import (
        generate_recommendations,
        haversine_km,
        parse_trade_orders_json,
        serialize_trade_orders,
        simulate_hub_transfer,
    )
    from components.reports import (
        build_csv_bundle,
        build_html_report,
        build_markdown_report,
        build_pdf_report,
    )

    # 1. Haversine distance sanity (Singapore -> Chennai ~2,900 km)
    d = haversine_km(1.2644, 103.8220, 13.0827, 80.2707)
    assert 2700 < d < 3200

    # 2. Recommendations engine covers supplier switch, reorder, SLA reroute, warehouse & weather
    risk_df = pd.DataFrame(
        [
            {
                "location_id": "HUB-TYO",
                "city": "Tokyo",
                "scenario": "supplier_halt",
                "risk_score": 18.3,
                "risk_category": "LOW",
                "critical_supplier_escalation": True,
                "operational_priority": "HIGH",
                "supplier_disruption_score": 98.0,
                "weather_severity_score": 10.0,
                "primary_driver": "supplier",
                "escalation_reason": "Tier-1 semiconductor supplier halted",
                "weather_data_status": "present",
            },
            {
                "location_id": "HUB-MAA",
                "city": "Chennai",
                "scenario": "port_storm",
                "risk_score": 68.0,
                "risk_category": "HIGH",
                "critical_supplier_escalation": False,
                "operational_priority": "HIGH",
                "supplier_disruption_score": 20.0,
                "weather_severity_score": 72.0,
                "primary_driver": "weather",
                "escalation_reason": "",
                "weather_data_status": "present",
            },
        ]
    )
    inv_df = pd.DataFrame(
        [
            {
                "location_id": "HUB-MAA",
                "sku_id": "SKU-MCU-001",
                "scenario": "port_storm",
                "days_of_supply": 2.4,
                "is_below_safety_stock": True,
                "is_below_reorder_point": True,
                "reorder_point": 800,
                "available_qty": 200,
            }
        ]
    )
    ship_df = pd.DataFrame(
        [
            {
                "dest_location_id": "HUB-MAA",
                "scenario": "port_storm",
                "is_sla_breached": True,
                "delay_minutes": 600,
            }
        ]
    )
    wh_df = pd.DataFrame(
        [
            {
                "location_id": "HUB-MAA",
                "scenario": "warehouse_congestion",
                "dock_utilization_pct": 95.0,
                "throughput_pct": 52.0,
            }
        ]
    )
    recs = generate_recommendations(risk_df, inv_df=inv_df, ship_df=ship_df, wh_df=wh_df)
    cats = set(recs["category"].tolist())
    assert "Supplier Switch" in cats
    assert "Weather Contingency" in cats
    assert "Emergency Reorder" in cats
    assert "Reroute / Expedite" in cats
    assert "Warehouse Load-Shed" in cats
    assert recs.iloc[0]["priority"] == "CRITICAL"

    # 3. Inter-hub trade quote + air faster & pricier than sea + FX conversion
    src = {"location_id": "HUB-SIN", "city": "Singapore", "currency": "SGD", "lat": 1.2644, "lon": 103.8220}
    dst = {"location_id": "HUB-MAA", "city": "Chennai", "currency": "INR", "lat": 13.0827, "lon": 80.2707}
    air_q = simulate_hub_transfer(
        sku_id="SKU-MCU-001",
        product_category="semiconductor",
        source_hub=src,
        dest_hub=dst,
        quantity=500,
        mode="air",
        src_days_of_supply=20.0,
        dest_days_of_supply=2.4,
        src_available_qty=2000,
        dest_available_qty=240,
        dest_risk_score=68.0,
        fx_rates={"INR": 84.5},
    )
    sea_q = simulate_hub_transfer(
        sku_id="SKU-MCU-001",
        product_category="semiconductor",
        source_hub=src,
        dest_hub=dst,
        quantity=500,
        mode="sea",
        fx_rates={"INR": 84.5},
    )
    assert air_q["eta_hours"] < sea_q["eta_hours"]
    assert air_q["freight_cost_usd_sim"] > sea_q["freight_cost_usd_sim"]
    assert air_q["total_landed_local"] == round(air_q["total_landed_usd_sim"] * 84.5, 2)
    assert air_q["dest_dos_after"] > air_q["dest_dos_before"]

    # 4. JSON export / import round-trip + invalid schema rejection
    serialized = serialize_trade_orders([air_q])
    loaded = parse_trade_orders_json(serialized)
    assert len(loaded) == 1 and loaded[0]["order_id"] == air_q["order_id"]
    with pytest.raises(ValueError):
        parse_trade_orders_json(json.dumps({"schema": "bad.v9", "orders": []}))
    with pytest.raises(ValueError):
        parse_trade_orders_json(json.dumps([{"order_id": "X", "sku_id": "S", "source_hub": "A", "dest_hub": "A", "quantity": 5, "mode": "air"}]))

    # 5. Report builders (MD, HTML, CSV)
    wx_df = pd.DataFrame(
        [{"location_id": "HUB-MAA", "country": "IN", "temp_c": 31.2, "wind_gust_kmh": 42.0, "precip_mm": 3.5, "severity_hint": "MODERATE"}]
    )
    marine_df = pd.DataFrame(
        [{"location_id": "HUB-MAA", "status": "coastal", "wave_height_m": 1.8, "swell_wave_height_m": 1.2, "sea_risk": "MODERATE"}]
    )
    common_kw = dict(
        title="Test Brief",
        analyst="UnitTest",
        scenario="ALL",
        risk_df=risk_df,
        recs_df=recs,
        wx_df=wx_df,
        fx_rates={"INR": 84.5, "SGD": 1.34},
        fx_as_of="2026-12-29",
        marine_df=marine_df,
        trade_orders=[air_q],
    )
    md = build_markdown_report(**common_kw)
    assert "HUB-TYO" in md and "USD/INR" in md and "SIMULATED" in md
    html_out = build_html_report(**common_kw)
    assert "<!DOCTYPE html>" in html_out and "HUB-MAA" in html_out
    csv_out = build_csv_bundle(recs)
    assert "Supplier Switch" in csv_out

    # 6. Binary PDF check (when fpdf2 is installed)
    pytest.importorskip("fpdf")
    pdf_bytes = build_pdf_report(**common_kw)
    assert isinstance(pdf_bytes, bytes) and pdf_bytes.startswith(b"%PDF") and len(pdf_bytes) > 1000


def test_live_api_graceful_fallback_without_network() -> None:
    pytest.importorskip("pandas")
    # Provide lightweight stub if streamlit is absent in minimal CI
    if "streamlit" not in sys.modules:
        st_stub = types.ModuleType("streamlit")
        st_stub.cache_data = lambda **kw: (lambda fn: fn)
        sys.modules["streamlit"] = st_stub

    from components import live_apis

    inland = live_apis._fetch_marine_raw("HUB-BLR", 12.9716, 77.5946, False)
    assert inland.ok and inland.payload["status"] == "inland"

    with patch("components.live_apis.requests.get", side_effect=OSError("offline")):
        fx = live_apis._fetch_fx_raw()
        fh = live_apis._fetch_fx_history_raw("USD", "INR", 90)
        fc = live_apis._fetch_forecast_raw("HUB-MAA", 13.08, 80.27)
        mr = live_apis._fetch_marine_raw("HUB-MAA", 13.08, 80.27, True)
    assert not fx.ok and "OSError" in (fx.error or "")
    assert not fh.ok and "OSError" in (fh.error or "")
    assert not fc.ok and "OSError" in (fc.error or "")
    assert not mr.ok and "OSError" in (mr.error or "")
