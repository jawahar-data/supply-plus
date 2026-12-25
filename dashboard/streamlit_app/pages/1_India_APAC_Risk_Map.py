"""SupplyPulse — Page 2: India/APAC Risk Map."""

from __future__ import annotations

import pydeck as pdk
import streamlit as st

from components.db import load_disruption_risk, load_latest_weather
from components.ui import (
    PRIORITY_COLORS,
    apply_page_style,
    check_query_state,
    render_provenance_banner,
    render_sidebar_controls,
)

st.set_page_config(page_title="SupplyPulse — India/APAC Risk Map", page_icon="🗺️", layout="wide")
apply_page_style()

st.title("India / APAC Hub Risk Map")
render_provenance_banner("Hub pins show simulated operational priority; weather overlay is REAL Open-Meteo")

scenario = render_sidebar_controls()
risk_res = load_disruption_risk(scenario)
wx_res = load_latest_weather()

if not check_query_state(risk_res, "hub disruption-risk scores"):
    st.stop()

df = risk_res.df.copy()

# Aggregate one pin per hub showing worst-case operational priority under current filter
hub_agg = (
    df.sort_values(["critical_supplier_escalation", "risk_score"], ascending=[False, False])
    .groupby("location_id", as_index=False)
    .first()
)

hub_agg["color"] = hub_agg["operational_priority"].map(lambda p: PRIORITY_COLORS.get(p, [120, 120, 120, 180]))
hub_agg["radius"] = 45000 + hub_agg["risk_score"].astype(float) * 2200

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
        "Weather Status: {weather_data_status}"
    ),
    "style": {"backgroundColor": "#0f172a", "color": "#f8fafc", "fontSize": "12px"},
}

st.pydeck_chart(pdk.Deck(layers=layers, initial_view_state=view, tooltip=tooltip, map_style="light"))
st.caption("Red outer ring indicates an active **Critical Tier-1 Supplier Escalation** (simulated).")

st.subheader("Hub-Level Drill-Down")
selected_hub = st.selectbox(
    "Select Hub",
    options=sorted(df["location_id"].unique()),
    format_func=lambda lid: f"{lid} — {df.loc[df['location_id'] == lid, 'city'].iloc[0]}",
)

hub_detail = df[df["location_id"] == selected_hub]
c1, c2 = st.columns([1.4, 1.0])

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
    st.markdown(f"**Latest REAL Open-Meteo Weather at `{selected_hub}`**")
    if wx_res.ok and not wx_res.empty:
        wrow = wx_res.df[wx_res.df["location_id"] == selected_hub]
        if wrow.empty:
            st.warning("No real weather observation found for this hub.")
        else:
            r = wrow.iloc[0]
            m1, m2 = st.columns(2)
            m1.metric("Temp (°C)", r["temp_c"])
            m2.metric("Wind Gust (km/h)", r["wind_gust_kmh"])
            m3, m4 = st.columns(2)
            m3.metric("Precip (mm)", r["precip_mm"])
            m4.metric("Pressure (hPa)", r["pressure_msl_hpa"])
            st.caption(f"Observed (UTC): `{r['observed_at']}` | Severity hint: `{r['severity_hint']}` | origin=`real`")
    else:
        st.info("Weather observations currently unavailable.")
