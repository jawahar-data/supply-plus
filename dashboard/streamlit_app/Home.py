"""SupplyPulse — Page 1: Executive Command Center."""

from __future__ import annotations

import plotly.express as px
import streamlit as st

from components.analytics import generate_recommendations
from components.db import (
    load_disruption_risk,
    load_dq_runs,
    load_inventory,
    load_latest_weather,
    load_shipments,
    load_warehouse_events,
)
from components.live_apis import fetch_all_coastal_marine_df, fetch_fx_rates
from components.ui import (
    PRIORITY_HEX,
    apply_page_style,
    check_query_state,
    render_fx_strip,
    render_hero,
    render_kpi_card,
    render_provenance_banner,
    render_sidebar_controls,
)

st.set_page_config(
    page_title="SupplyPulse — Executive Overview",
    page_icon="📡",
    layout="wide",
)
apply_page_style()

render_hero(
    "SupplyPulse — Executive Command Center",
    "Automotive Electronics Supply Chain Disruption Intelligence • India / APAC • Live APIs + Prescriptive Actions",
)
render_provenance_banner("Simulated risk outcomes paired with real Open-Meteo weather & ECB FX rates")

scenario = render_sidebar_controls()

# Live FX ticker strip + coastal marine alert (graceful fallback, 15m cache)
fx_res = fetch_fx_rates("USD")
render_fx_strip(
    fx_res.payload.get("rates") if fx_res.ok else None,
    as_of=fx_res.payload.get("as_of_date", "") if fx_res.ok else "",
    error=fx_res.error if not fx_res.ok else None,
)
marine_df = fetch_all_coastal_marine_df()
if not marine_df.empty:
    elev = marine_df[marine_df["sea_risk"].isin(["MODERATE", "HIGH"])]
    if not elev.empty:
        ports_txt = ", ".join(f"{r['location_id']} ({r['wave_height_m']}m)" for _, r in elev.iterrows())
        st.info(f"**Live Coastal Marine Watch (`REAL` Open-Meteo Marine):** Elevated wave height at {ports_txt}.")

risk_res = load_disruption_risk(scenario)
wx_res = load_latest_weather()
dq_res = load_dq_runs(limit=1)
inv_res = load_inventory(scenario)
ship_res = load_shipments(scenario)
wh_res = load_warehouse_events(scenario)

if not check_query_state(risk_res, "Gold disruption-risk outcomes (gold.fact_disruption_risk)"):
    st.stop()

df = risk_res.df.copy()
recs_df = generate_recommendations(
    df,
    inv_df=inv_res.df if inv_res.ok else None,
    ship_df=ship_res.df if ship_res.ok else None,
    wh_df=wh_res.df if wh_res.ok else None,
)

# Styled KPI cards
high_composite = int(df["risk_category"].isin(["HIGH", "CRITICAL"]).sum())
escalations = int(df["critical_supplier_escalation"].sum())
high_priority = int(df["operational_priority"].isin(["HIGH", "CRITICAL"]).sum())
avg_score = float(df["risk_score"].mean())
max_score = float(df["risk_score"].max())

c1, c2, c3, c4, c5 = st.columns(5)
with c1:
    render_kpi_card("Hub-Scenario Rows", len(df), f"Scope: {scenario}", "#38bdf8")
with c2:
    render_kpi_card("High/Crit (Composite)", high_composite, "Weighted 0-100 score", "#f59e0b")
with c3:
    render_kpi_card("Supplier Escalations", escalations, "Tier-1 halt override", "#ef4444")
with c4:
    render_kpi_card("High/Crit (Op. Priority)", high_priority, "Post-escalation priority", "#ea580c")
with c5:
    render_kpi_card("Avg / Max Risk", f"{avg_score:.1f} / {max_score:.1f}", f"{len(recs_df)} actions generated", "#10b981")

if escalations > 0:
    esc_rows = df[df["critical_supplier_escalation"]]
    hubs_list = ", ".join(sorted(esc_rows["location_id"].unique()))
    st.warning(
        f"**Critical Tier-1 Supplier Escalation Active (Simulated):** `{escalations}` hub-scenario row(s) "
        f"escalated ({hubs_list}). Composite scores remain preserved; Operational Priority is elevated to at least **HIGH**."
    )

col_l, col_r = st.columns([1.2, 1.0])

with col_l:
    st.subheader("Operational Priority by Simulated Scenario")
    dist = df.groupby(["scenario", "operational_priority"], as_index=False).size()
    fig = px.bar(
        dist,
        x="scenario",
        y="size",
        color="operational_priority",
        barmode="stack",
        color_discrete_map=PRIORITY_HEX,
        category_orders={"operational_priority": ["LOW", "MODERATE", "HIGH", "CRITICAL"]},
        labels={"size": "Hub Rows", "operational_priority": "Operational Priority"},
    )
    fig.update_layout(height=320, margin=dict(l=10, r=10, t=20, b=10))
    st.plotly_chart(fig, use_container_width=True)

with col_r:
    st.subheader("Top Prescriptive Actions Right Now")
    if recs_df.empty:
        st.info("No urgent actions triggered under the current filter.")
    else:
        st.dataframe(
            recs_df[["priority", "location_id", "category", "trigger_metric", "recommended_action"]].head(6),
            use_container_width=True,
            hide_index=True,
            height=265,
        )
        st.caption("Open **Recommendations & Trade** for the full action plan, live 7-day forecast, marine waves & trade simulator.")

st.subheader("Latest Real Open-Meteo Weather Snapshot")
if check_query_state(wx_res, "real weather observations"):
    wdf = wx_res.df[["location_id", "country", "temp_c", "wind_gust_kmh", "precip_mm", "severity_hint", "observed_at"]]
    st.dataframe(wdf, use_container_width=True, hide_index=True, height=240)

st.subheader("Latest Simulated Disruption-Risk Outcomes (with Operational Priority)")
display_cols = [
    "location_id",
    "city",
    "scenario",
    "event_date",
    "risk_score",
    "risk_category",
    "critical_supplier_escalation",
    "operational_priority",
    "primary_driver",
    "weather_data_status",
    "provenance_summary",
]
st.dataframe(
    df[display_cols].sort_values(
        by=["critical_supplier_escalation", "risk_score"], ascending=[False, False]
    ),
    use_container_width=True,
    hide_index=True,
)

if dq_res.ok and not dq_res.empty:
    latest_dq = dq_res.df.iloc[0]
    st.caption(
        f"Latest DQ gate (`{latest_dq['dq_run_id']}`): **{latest_dq['overall_status']}** "
        f"({latest_dq['passed_checks']}/{latest_dq['total_checks']} passed, "
        f"blocking_failed={latest_dq['blocking_failed']}, warnings={latest_dq['warnings_failed']})."
    )
