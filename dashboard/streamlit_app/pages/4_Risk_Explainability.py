"""SupplyPulse — Page 5: Risk Explainability (with Gauge & Radar Comparison)."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from components.db import load_disruption_risk
from components.live_apis import fetch_fx_rates, fetch_hub_forecast, fetch_hub_marine
from components.ui import (
    PRIORITY_HEX,
    apply_page_style,
    check_query_state,
    render_driver_radar,
    render_fx_strip,
    render_hero,
    render_provenance_banner,
    render_risk_gauge,
    render_sidebar_controls,
)

st.set_page_config(
    page_title="SupplyPulse — Risk Explainability",
    page_icon="🔍",
    layout="wide",
)
apply_page_style()

render_hero(
    "Risk Explainability Lab",
    "Formula: 0.25*weather (REAL) + 0.25*delay + 0.20*inventory + 0.15*supplier + 0.15*warehouse (SIMULATED)",
)
render_provenance_banner("Transparent mathematical decomposition with critical-supplier escalation override + live forward outlook")

scenario = render_sidebar_controls()
fx_res = fetch_fx_rates("USD")
render_fx_strip(fx_res.payload.get("rates") if fx_res.ok else None, fx_res.payload.get("as_of_date", "") if fx_res.ok else "", fx_res.error)
risk_res = load_disruption_risk(scenario)

if not check_query_state(risk_res, "risk explainability records"):
    st.stop()

df = risk_res.df.copy()
df["label"] = df["location_id"] + " | " + df["scenario"] + " | " + df["event_date"].astype(str)

sc1, sc2 = st.columns(2)
with sc1:
    selected = st.selectbox("Inspect Hub-Scenario Record", options=df["label"].tolist(), index=0)
with sc2:
    compare_opt = st.selectbox("Overlay Comparison (Optional)", options=["None"] + df["label"].tolist(), index=0)

row = df[df["label"] == selected].iloc[0]
compare_row = df[df["label"] == compare_opt].iloc[0] if compare_opt != "None" else None

g1, g2 = st.columns([1.0, 1.2])
with g1:
    st.plotly_chart(
        render_risk_gauge(float(row["risk_score"]), str(row["operational_priority"]), title=f"{row['location_id']} Score"),
        use_container_width=True,
    )
    c1, c2, c3 = st.columns(3)
    c1.metric("Composite Category", row["risk_category"])
    c2.metric("Operational Priority", row["operational_priority"])
    c3.metric("Weather Status", row["weather_data_status"].upper())

with g2:
    st.plotly_chart(render_driver_radar(row, compare_row), use_container_width=True)

# Live external forward outlook for the selected hub
fc_res = fetch_hub_forecast(str(row["location_id"]))
mr_res = fetch_hub_marine(str(row["location_id"]))
outlook_parts: list[str] = []
if fc_res.ok and fc_res.payload.get("rows"):
    frows = fc_res.payload["rows"]
    max_g = max(float(x["wind_gust_max_kmh"] or 0.0) for x in frows)
    max_p = max(float(x["precip_sum_mm"] or 0.0) for x in frows)
    worst_risk = "HIGH" if any(x["forecast_risk"] == "HIGH" for x in frows) else ("MODERATE" if any(x["forecast_risk"] == "MODERATE" for x in frows) else "LOW")
    outlook_parts.append(f"**7-Day Forecast (REAL):** max gust `{max_g:.1f} km/h`, max rain `{max_p:.1f} mm`, peak risk **`{worst_risk}`**")
if mr_res.ok and mr_res.payload.get("status") == "coastal":
    outlook_parts.append(f"**Live Marine (REAL):** wave `{mr_res.payload.get('wave_height_m')} m`, sea risk **`{mr_res.payload.get('sea_risk')}`**")
if outlook_parts:
    st.info(" • ".join(outlook_parts))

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
    fig.update_layout(height=340, margin=dict(l=10, r=10, t=40, b=10))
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
