"""SupplyPulse — Page 2: India/APAC Risk Map (with Live Weather, Forecast & Marine)."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import pydeck as pdk
import streamlit as st

from components.db import load_disruption_risk, load_latest_weather
from components.live_apis import (
    HUB_BY_ID,
    fetch_all_coastal_marine_df,
    fetch_fx_rates,
    fetch_hub_forecast,
)
from components.ui import (
    PRIORITY_COLORS,
    apply_page_style,
    check_query_state,
    render_fx_strip,
    render_hero,
    render_kpi_card,
    render_provenance_banner,
    render_sidebar_controls,
)

st.set_page_config(page_title="SupplyPulse — India/APAC Risk Map", page_icon="🗺️", layout="wide")
apply_page_style()

render_hero(
    "India / APAC Hub Risk Map",
    "Interactive Hub Risk Pins • Live Open-Meteo 7-Day Forecast & Coastal Marine Waves • Tier-1 Escalations",
)
render_provenance_banner("Hub pins show simulated operational priority; weather, forecast & marine waves are REAL APIs")

scenario = render_sidebar_controls()
fx_res = fetch_fx_rates("USD")
render_fx_strip(fx_res.payload.get("rates") if fx_res.ok else None, fx_res.payload.get("as_of_date", "") if fx_res.ok else "", fx_res.error)

risk_res = load_disruption_risk(scenario)
wx_res = load_latest_weather()
marine_df = fetch_all_coastal_marine_df()

if not check_query_state(risk_res, "hub disruption-risk scores"):
    st.stop()

df = risk_res.df.copy()

# Aggregate one pin per hub showing worst-case operational priority under current filter
hub_agg = (
    df.sort_values(["critical_supplier_escalation", "risk_score"], ascending=[False, False])
    .groupby("location_id", as_index=False)
    .first()
)

if not marine_df.empty:
    hub_agg = hub_agg.merge(
        marine_df[["location_id", "wave_height_m", "swell_wave_height_m", "sea_risk"]],
        on="location_id",
        how="left",
    )
    hub_agg["wave_display"] = hub_agg["wave_height_m"].apply(lambda v: f"{v:.2f} m" if pd.notna(v) else "Inland")
else:
    hub_agg["wave_display"] = "N/A"
    hub_agg["sea_risk"] = "N/A"

hub_agg["color"] = hub_agg["operational_priority"].map(lambda p: PRIORITY_COLORS.get(p, [120, 120, 120, 180]))
hub_agg["radius"] = 45000 + hub_agg["risk_score"].astype(float) * 2200

# Quick summary KPIs
m1, m2, m3, m4 = st.columns(4)
coastal_only = marine_df[marine_df["status"] == "coastal"] if not marine_df.empty else pd.DataFrame()
max_wave = coastal_only["wave_height_m"].dropna().max() if (not coastal_only.empty and coastal_only["wave_height_m"].notna().any()) else None
with m1:
    render_kpi_card("Active Hubs", len(hub_agg), "India / APAC network", "#38bdf8")
with m2:
    render_kpi_card("Escalated Hubs", int(hub_agg["critical_supplier_escalation"].sum()), "Red outer ring", "#ef4444")
with m3:
    render_kpi_card("Max Live Wave (REAL)", f"{max_wave:.2f} m" if max_wave is not None else "N/A", "Open-Meteo Marine", "#06b6d4")
with m4:
    elev_sea = int(coastal_only["sea_risk"].isin(["MODERATE", "HIGH"]).sum()) if not coastal_only.empty else 0
    render_kpi_card("Elevated Sea Ports", elev_sea, "Wave/swell >= 1.5m", "#f59e0b")

layers = [
    pdk.Layer(
        "ScatterplotLayer",
        data=hub_agg,
        get_position="[lon, lat]",
        get_fill_color="color",
        get_radius="radius",
        pickable=True,
        auto_highlight=True,
    )
]

esc_df = hub_agg[hub_agg["critical_supplier_escalation"]]
if not esc_df.empty:
    layers.append(
        pdk.Layer(
            "ScatterplotLayer",
            data=esc_df,
            get_position="[lon, lat]",
            filled=False,
            stroked=True,
            get_line_color=[255, 50, 50, 255],
            line_width_min_pixels=4,
            get_radius="radius + 90000",
            pickable=False,
        )
    )

view = pdk.ViewState(latitude=16.5, longitude=98.0, zoom=3.3, pitch=0)
tooltip = {
    "html": (
        "<b>{location_id} — {city}, {country}</b><br/>"
        "Scenario (Simulated): {scenario}<br/>"
        "Composite Score: <b>{risk_score}</b> ({risk_category})<br/>"
        "Operational Priority: <b>{operational_priority}</b><br/>"
        "Escalation: {critical_supplier_escalation}<br/>"
        "Primary Driver: {primary_driver}<br/>"
        "Live Wave (REAL): <b>{wave_display}</b> (sea risk: {sea_risk})"
    ),
    "style": {"backgroundColor": "#0f172a", "color": "#f8fafc", "fontSize": "12px"},
}

st.pydeck_chart(pdk.Deck(layers=layers, initial_view_state=view, tooltip=tooltip, map_style="light"))
st.caption("Red outer ring indicates an active **Critical Tier-1 Supplier Escalation** (simulated). Live wave readings come from Open-Meteo Marine (`REAL`).")

st.subheader("Hub-Level Drill-Down (Warehouse Gold + Live Real APIs)")
selected_hub = st.selectbox(
    "Select Hub",
    options=sorted(df["location_id"].unique()),
    format_func=lambda lid: f"{lid} — {df.loc[df['location_id'] == lid, 'city'].iloc[0]}",
)

hub_detail = df[df["location_id"] == selected_hub]
c1, c2 = st.columns([1.25, 1.0])

with c1:
    st.markdown(f"**Simulated Scenario Outcomes at `{selected_hub}`**")
    st.dataframe(
        hub_detail[
            [
                "scenario",
                "event_date",
                "risk_score",
                "risk_category",
                "critical_supplier_escalation",
                "operational_priority",
                "primary_driver",
                "escalation_reason",
            ]
        ],
        use_container_width=True,
        hide_index=True,
    )

with c2:
    st.markdown(f"**Latest REAL Weather & Marine at `{selected_hub}`**")
    if wx_res.ok and not wx_res.empty:
        wrow = wx_res.df[wx_res.df["location_id"] == selected_hub]
        if wrow.empty:
            st.warning("No real weather observation found for this hub.")
        else:
            r = wrow.iloc[0]
            a1, a2 = st.columns(2)
            a1.metric("Temp (°C)", r["temp_c"])
            a2.metric("Wind Gust (km/h)", r["wind_gust_kmh"])
            a3, a4 = st.columns(2)
            a3.metric("Precip (mm)", r["precip_mm"])
            a4.metric("Pressure (hPa)", r["pressure_msl_hpa"])
            st.caption(f"DB Observed (UTC): `{r['observed_at']}` | Hint: `{r['severity_hint']}` | origin=`real`")
    if not marine_df.empty:
        mrow = marine_df[marine_df["location_id"] == selected_hub]
        if not mrow.empty:
            mr = mrow.iloc[0]
            if mr["status"] == "coastal":
                st.info(
                    f"**Live Marine (REAL):** Wave `{mr['wave_height_m']} m` • Swell `{mr['swell_wave_height_m']} m` • "
                    f"Period `{mr['wave_period_s']} s` • Sea Risk: **`{mr['sea_risk']}`**"
                )
            else:
                st.caption("Inland hub (no coastal marine reading).")

# Live 7-day forecast for selected hub
fc_res = fetch_hub_forecast(selected_hub)
if fc_res.ok:
    fdf = pd.DataFrame(fc_res.payload["rows"])
    fig_fc = px.line(
        fdf,
        x="date",
        y=["wind_gust_max_kmh", "precip_sum_mm", "temp_max_c"],
        markers=True,
        title=f"Live 7-Day Open-Meteo Forecast — {selected_hub} ({HUB_BY_ID.get(selected_hub, {}).get('city', '')}) [REAL]",
        labels={"value": "Value (km/h, mm, °C)", "variable": "Metric"},
    )
    fig_fc.update_layout(height=280, margin=dict(l=10, r=10, t=40, b=10))
    st.plotly_chart(fig_fc, use_container_width=True)
    st.caption(f"Forecast fetched UTC: `{fc_res.fetched_at}` | Source: `{fc_res.source}` | origin=`real`")
