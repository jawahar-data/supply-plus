"""SupplyPulse — Page 5: Risk Explainability."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from components.db import load_disruption_risk
from components.ui import (
    PRIORITY_HEX,
    apply_page_style,
    check_query_state,
    render_provenance_banner,
    render_sidebar_controls,
)

st.set_page_config(
    page_title="SupplyPulse — Risk Explainability",
    page_icon="🔍",
    layout="wide",
)
apply_page_style()

st.title("Risk Explainability")
render_provenance_banner(
    "Composite formula: 0.25*weather (REAL) + 0.25*delay + 0.20*inventory + 0.15*supplier + 0.15*warehouse (SIMULATED)"
)

scenario = render_sidebar_controls()
risk_res = load_disruption_risk(scenario)

if not check_query_state(risk_res, "risk explainability records"):
    st.stop()

df = risk_res.df.copy()
df["label"] = df["location_id"] + " | " + df["scenario"] + " | " + df["event_date"].astype(str)

selected = st.selectbox("Inspect Hub-Scenario Record", options=df["label"].tolist(), index=0)
row = df[df["label"] == selected].iloc[0]

c1, c2, c3, c4 = st.columns(4)
c1.metric("Composite Risk Score", f"{row['risk_score']:.2f} / 100")
c2.metric("Composite Category", row["risk_category"])
c3.metric("Operational Priority", row["operational_priority"])
c4.metric("Weather Data Status", row["weather_data_status"].upper())

if bool(row["critical_supplier_escalation"]):
    st.error(
        f"**Critical Tier-1 Supplier Escalation:** {row['escalation_reason']}\n\n"
        f"*Composite score `{row['risk_score']:.2f}` (`{row['risk_category']}`) is preserved unchanged; "
        f"operational priority is elevated to `{row['operational_priority']}` because fixed 15% weighting "
        "can dilute a halted upstream supplier hub.*"
    )

if row["weather_data_status"] == "missing":
    st.warning(
        "**Missing Real Weather Data:** Weather component defaults to `0.00` and is **explicitly flagged as missing** "
        "— never treated as clear weather."
    )

comp_df = pd.DataFrame(
    [
        {"Component": "Weather Severity (25%)", "Raw Score": float(row["weather_severity_score"]), "Weight": 0.25, "Provenance": "REAL (Open-Meteo)"},
        {"Component": "Shipment Delay (25%)", "Raw Score": float(row["shipment_delay_score"]), "Weight": 0.25, "Provenance": "SIMULATED"},
        {"Component": "Inventory Shortage (20%)", "Raw Score": float(row["inventory_shortage_score"]), "Weight": 0.20, "Provenance": "SIMULATED"},
        {"Component": "Supplier Disruption (15%)", "Raw Score": float(row["supplier_disruption_score"]), "Weight": 0.15, "Provenance": "SIMULATED"},
        {"Component": "Warehouse Congestion (15%)", "Raw Score": float(row["warehouse_congestion_score"]), "Weight": 0.15, "Provenance": "SIMULATED"},
    ]
)
comp_df["Weighted Contribution"] = (comp_df["Raw Score"] * comp_df["Weight"]).round(2)

col_a, col_b = st.columns([1.2, 1.0])
with col_a:
    fig = px.bar(
        comp_df,
        x="Component",
        y="Raw Score",
        color="Provenance",
        range_y=[0, 105],
        color_discrete_map={"REAL (Open-Meteo)": "#16a34a", "SIMULATED": "#d97706"},
        title=f"Component Scores (0-100) — Primary Driver: {row['primary_driver']}",
    )
    fig.update_layout(height=360, margin=dict(l=10, r=10, t=40, b=10))
    st.plotly_chart(fig, use_container_width=True)

with col_b:
    st.subheader("Weighted Contribution Breakdown")
    st.dataframe(comp_df, use_container_width=True, hide_index=True)
    st.markdown(f"**Contributing Factors:**\n\n`{row['contributing_factors']}`")
    st.markdown(f"**Provenance Summary:** `{row['provenance_summary']}` (`is_simulated_outcome={row['is_simulated_outcome']}`)")

st.subheader("All Rows — Composite vs Operational Priority")
fig2 = px.scatter(
    df,
    x="risk_score",
    y="supplier_disruption_score",
    color="operational_priority",
    symbol="critical_supplier_escalation",
    color_discrete_map=PRIORITY_HEX,
    hover_data=["location_id", "scenario", "risk_category", "primary_driver", "weather_data_status"],
    title="Detecting Escalated Supplier Hubs vs Composite Risk Score",
)
fig2.update_layout(height=340, margin=dict(l=10, r=10, t=40, b=10))
st.plotly_chart(fig2, use_container_width=True)
