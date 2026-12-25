"""SupplyPulse — Page 3: Shipment & Inventory Intelligence."""

from __future__ import annotations

import plotly.express as px
import streamlit as st

from components.db import load_inventory, load_shipments, load_warehouse_events
from components.ui import (
    apply_page_style,
    check_query_state,
    render_provenance_banner,
    render_sidebar_controls,
)

st.set_page_config(
    page_title="SupplyPulse — Shipment & Inventory",
    page_icon="📦",
    layout="wide",
)
apply_page_style()

st.title("Shipment & Inventory Intelligence")
render_provenance_banner("All shipments, inventory snapshots & warehouse congestion metrics on this page are SIMULATED")

scenario = render_sidebar_controls()
shp_res = load_shipments(scenario)
inv_res = load_inventory(scenario)
wh_res = load_warehouse_events(scenario)

tab1, tab2, tab3 = st.tabs(["Shipment Delays", "Inventory Shortages", "Warehouse Congestion"])

with tab1:
    if check_query_state(shp_res, "simulated shipments"):
        sdf = shp_res.df.copy()
        k1, k2, k3 = st.columns(3)
        k1.metric("Simulated Shipments", len(sdf))
        k2.metric("SLA Breached", int(sdf["is_sla_breached"].sum()))
        k3.metric("Avg Positive Delay (min)", f"{sdf['delay_minutes'].clip(lower=0).mean():.0f}")

        fig_shp = px.box(
            sdf,
            x="scenario",
            y="delay_minutes",
            color="product_category",
            labels={"delay_minutes": "Delay (minutes)", "product_category": "Category"},
            title="Shipment Delay Distribution by Scenario & Automotive Component",
        )
        fig_shp.update_layout(height=360, margin=dict(l=10, r=10, t=40, b=10))
        st.plotly_chart(fig_shp, use_container_width=True)
        st.dataframe(
            sdf[
                [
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
            ].head(40),
            use_container_width=True,
            hide_index=True,
        )

with tab2:
    if check_query_state(inv_res, "simulated inventory snapshots"):
        idf = inv_res.df.copy()
        k1, k2, k3 = st.columns(3)
        k1.metric("Warehouse x SKU Snapshots", len(idf))
        k2.metric("Below Safety Stock", int(idf["is_below_safety_stock"].sum()))
        k3.metric("Min Days of Supply", f"{idf['days_of_supply'].min():.2f} d")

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
        st.dataframe(
            idf[
                [
                    "warehouse_id",
                    "city",
                    "scenario",
                    "sku_id",
                    "product_category",
                    "available_qty",
                    "safety_stock",
                    "days_of_supply",
                    "is_below_safety_stock",
                    "data_origin",
                ]
            ].head(40),
            use_container_width=True,
            hide_index=True,
        )

with tab3:
    if check_query_state(wh_res, "simulated warehouse events"):
        wdf = wh_res.df.copy()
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
