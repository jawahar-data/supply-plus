"""SupplyPulse — Page 3: Shipment & Inventory Intelligence (with Live FX & Marine)."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from components.analytics import estimate_unit_cost_usd
from components.db import load_inventory, load_shipments, load_warehouse_events
from components.live_apis import HUB_BY_ID, fetch_all_coastal_marine_df, fetch_fx_rates
from components.ui import (
    apply_page_style,
    check_query_state,
    render_fx_strip,
    render_hero,
    render_kpi_card,
    render_provenance_banner,
    render_sidebar_controls,
)

st.set_page_config(
    page_title="SupplyPulse — Shipment & Inventory",
    page_icon="📦",
    layout="wide",
)
apply_page_style()

render_hero(
    "Shipment & Inventory Intelligence",
    "Operational Delays, Safety-Stock Exposure & Warehouse Congestion • Enriched with Live ECB FX & Marine Waves",
)
render_provenance_banner("Shipments, inventory & warehouse events are SIMULATED; FX rates & wave heights are REAL live APIs")

scenario = render_sidebar_controls()
fx_res = fetch_fx_rates("USD")
fx_rates = fx_res.payload.get("rates") if fx_res.ok else None
render_fx_strip(fx_rates, fx_res.payload.get("as_of_date", "") if fx_res.ok else "", fx_res.error)

shp_res = load_shipments(scenario)
inv_res = load_inventory(scenario)
wh_res = load_warehouse_events(scenario)
marine_df = fetch_all_coastal_marine_df()

tab1, tab2, tab3 = st.tabs(["Shipment Delays", "Inventory Shortages", "Warehouse Congestion"])

with tab1:
    if check_query_state(shp_res, "simulated shipments"):
        sdf = shp_res.df.copy()
        if not marine_df.empty:
            sdf = sdf.merge(
                marine_df[["location_id", "wave_height_m", "sea_risk"]].rename(
                    columns={"location_id": "dest_location_id", "wave_height_m": "dest_live_wave_m", "sea_risk": "dest_sea_risk"}
                ),
                on="dest_location_id",
                how="left",
            )
        k1, k2, k3, k4 = st.columns(4)
        with k1:
            render_kpi_card("Simulated Shipments", len(sdf), f"Scope: {scenario}", "#38bdf8")
        with k2:
            render_kpi_card("SLA Breached", int(sdf["is_sla_breached"].sum()), "Late vs 24h SLA", "#ef4444")
        with k3:
            render_kpi_card("Avg Positive Delay", f"{sdf['delay_minutes'].clip(lower=0).mean():.0f} min", "Mean delay floor 0", "#f59e0b")
        with k4:
            high_sea_cnt = int((sdf["dest_sea_risk"] == "HIGH").sum()) if "dest_sea_risk" in sdf.columns else 0
            render_kpi_card("Dest. High Sea Risk", high_sea_cnt, "REAL Open-Meteo Marine", "#06b6d4")

        fig_shp = px.box(
            sdf,
            x="scenario",
            y="delay_minutes",
            color="product_category",
            labels={"delay_minutes": "Delay (minutes)", "product_category": "Category"},
            title="Shipment Delay Distribution by Scenario & Automotive Component (Simulated)",
        )
        fig_shp.update_layout(height=360, margin=dict(l=10, r=10, t=40, b=10))
        st.plotly_chart(fig_shp, use_container_width=True)
        cols = [
            "shipment_id",
            "scenario",
            "origin_location_id",
            "dest_location_id",
            "nearest_location_id",
            "sku_id",
            "product_category",
            "event_type",
            "delay_minutes",
            "is_sla_breached",
            "data_origin",
        ]
        if "dest_live_wave_m" in sdf.columns:
            cols += ["dest_live_wave_m", "dest_sea_risk"]
        st.dataframe(sdf[cols].head(50), use_container_width=True, hide_index=True)

with tab2:
    if check_query_state(inv_res, "simulated inventory snapshots"):
        idf = inv_res.df.copy()
        # Enrich with simulated USD replacement value + REAL live FX local currency
        idf["est_value_usd_sim"] = (
            idf["available_qty"].astype(float) * idf["product_category"].apply(estimate_unit_cost_usd)
        ).round(0)
        if fx_rates:
            def _to_local(row: pd.Series) -> str:
                ccy = HUB_BY_ID.get(str(row["location_id"]), {}).get("currency", "USD")
                if ccy == "USD":
                    return f"USD {row['est_value_usd_sim']:,.0f}"
                if ccy in fx_rates:
                    return f"{ccy} {row['est_value_usd_sim'] * float(fx_rates[ccy]):,.0f}"
                return f"{ccy} N/A"

            idf["est_value_local_live_fx"] = idf.apply(_to_local, axis=1)

        k1, k2, k3, k4 = st.columns(4)
        with k1:
            render_kpi_card("Warehouse × SKU", len(idf), f"Scope: {scenario}", "#38bdf8")
        with k2:
            render_kpi_card("Below Safety Stock", int(idf["is_below_safety_stock"].sum()), "Urgent reorder trigger", "#ef4444")
        with k3:
            render_kpi_card("Min Days of Supply", f"{idf['days_of_supply'].min():.2f} d", "Lowest SKU buffer", "#f59e0b")
        with k4:
            render_kpi_card("Est. Stock Value", f"${idf['est_value_usd_sim'].sum() / 1e6:.2f}M", "Simulated USD (live FX in table)", "#10b981")

        fig_inv = px.bar(
            idf.groupby(["scenario", "product_category"], as_index=False)["days_of_supply"].mean(),
            x="scenario",
            y="days_of_supply",
            color="product_category",
            barmode="group",
            title="Average Days of Supply by Scenario & Component Category (Simulated)",
        )
        fig_inv.add_hline(y=4.0, line_dash="dash", line_color="red", annotation_text="Safety Stock (4d)")
        fig_inv.update_layout(height=360, margin=dict(l=10, r=10, t=40, b=10))
        st.plotly_chart(fig_inv, use_container_width=True)
        inv_cols = [
            "warehouse_id",
            "city",
            "scenario",
            "sku_id",
            "product_category",
            "available_qty",
            "safety_stock",
            "days_of_supply",
            "is_below_safety_stock",
            "est_value_usd_sim",
        ]
        if "est_value_local_live_fx" in idf.columns:
            inv_cols.append("est_value_local_live_fx")
        inv_cols.append("data_origin")
        st.dataframe(idf[inv_cols].head(50), use_container_width=True, hide_index=True)

with tab3:
    if check_query_state(wh_res, "simulated warehouse events"):
        wdf = wh_res.df.copy()
        w1, w2, w3, w4 = st.columns(4)
        with w1:
            render_kpi_card("Warehouse Events", len(wdf), f"Scope: {scenario}", "#38bdf8")
        with w2:
            render_kpi_card("Avg Dock Util.", f"{wdf['dock_utilization_pct'].mean():.1f}%", "Threshold: 85%", "#f59e0b")
        with w3:
            render_kpi_card("Min Throughput", f"{wdf['throughput_pct'].min():.1f}%", "Threshold: 70%", "#ef4444")
        with w4:
            cong_cnt = int(((wdf["dock_utilization_pct"] >= 85) | (wdf["throughput_pct"] <= 70)).sum())
            render_kpi_card("Congested Records", cong_cnt, "Load-shed candidates", "#a855f7")

        fig_wh = px.scatter(
            wdf,
            x="dock_utilization_pct",
            y="throughput_pct",
            color="status",
            symbol="scenario",
            hover_data=["warehouse_id", "location_id", "event_type"],
            title="Warehouse Throughput vs Dock Utilization (Simulated)",
        )
        fig_wh.update_layout(height=360, margin=dict(l=10, r=10, t=40, b=10))
        st.plotly_chart(fig_wh, use_container_width=True)
        st.dataframe(wdf, use_container_width=True, hide_index=True)
