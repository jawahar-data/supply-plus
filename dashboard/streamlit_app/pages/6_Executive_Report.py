"""SupplyPulse — Page 7: One-Click Executive Disruption Report Generator (PDF / HTML / MD / CSV)."""

from __future__ import annotations

import streamlit as st

from components.analytics import generate_recommendations
from components.db import (
    load_disruption_risk,
    load_inventory,
    load_latest_weather,
    load_shipments,
    load_warehouse_events,
)
from components.live_apis import fetch_all_coastal_marine_df, fetch_fx_rates
from components.reports import (
    build_csv_bundle,
    build_html_report,
    build_markdown_report,
    build_pdf_report,
)
from components.ui import (
    apply_page_style,
    render_hero,
    render_kpi_card,
    render_provenance_banner,
    render_sidebar_controls,
)

st.set_page_config(
    page_title="SupplyPulse — Executive Report Generator",
    page_icon="📄",
    layout="wide",
)
apply_page_style()

render_hero(
    "Executive Report Generator",
    "One-click Disruption Brief combining Gold Risk Outcomes, Prescriptive Actions, Live APIs & Trade Orders",
)
render_provenance_banner("Reports include explicit REAL vs. SIMULATED provenance disclaimers automatically")

scenario = render_sidebar_controls()
trade_orders = st.session_state.get("trade_orders", [])

cfg1, cfg2, cfg3 = st.columns([1.4, 1.0, 1.0])
report_title = cfg1.text_input("Report Title", value="SupplyPulse Executive Disruption Brief")
analyst_name = cfg2.text_input("Prepared By", value="SupplyPulse Analytics")
include_live = cfg3.checkbox("Include Live FX & Marine APIs", value=True)
include_trade = st.checkbox(f"Include Queued Simulated Trade Orders ({len(trade_orders)} in session)", value=bool(trade_orders))

risk_res = load_disruption_risk(scenario)
inv_res = load_inventory(scenario)
ship_res = load_shipments(scenario)
wh_res = load_warehouse_events(scenario)
wx_res = load_latest_weather()

fx_rates = None
fx_as_of = ""
marine_df = None
if include_live:
    with st.spinner("Fetching latest real FX & coastal marine snapshots..."):
        fx_res = fetch_fx_rates("USD")
        if fx_res.ok:
            fx_rates = fx_res.payload.get("rates")
            fx_as_of = fx_res.payload.get("as_of_date", "")
        marine_df = fetch_all_coastal_marine_df()

risk_df = risk_res.df if risk_res.ok else None
wx_df = wx_res.df if wx_res.ok else None
recs_df = generate_recommendations(
    risk_df,
    inv_df=inv_res.df if inv_res.ok else None,
    ship_df=ship_res.df if ship_res.ok else None,
    wh_df=wh_res.df if wh_res.ok else None,
    marine_df=marine_df,
)
selected_orders = trade_orders if include_trade else []

k1, k2, k3, k4 = st.columns(4)
with k1:
    render_kpi_card("Risk Rows", len(risk_df) if risk_df is not None else 0, f"Scenario: {scenario}", "#38bdf8")
with k2:
    render_kpi_card("Recommendations", len(recs_df), "Prioritized action items", "#10b981")
with k3:
    render_kpi_card("Live FX / Marine", "Included" if include_live else "Skipped", f"FX pairs: {len(fx_rates) if fx_rates else 0}", "#f59e0b")
with k4:
    render_kpi_card("Trade Orders", len(selected_orders), "From Trade Simulator", "#a855f7")

kwargs = dict(
    title=report_title,
    analyst=analyst_name,
    scenario=scenario,
    risk_df=risk_df,
    recs_df=recs_df,
    wx_df=wx_df,
    fx_rates=fx_rates,
    fx_as_of=fx_as_of,
    marine_df=marine_df,
    trade_orders=selected_orders,
)

md_text = build_markdown_report(**kwargs)
html_text = build_html_report(**kwargs)
csv_text = build_csv_bundle(recs_df)
pdf_bytes = build_pdf_report(**kwargs)

st.subheader("Download Executive Brief")
d1, d2, d3, d4 = st.columns(4)
d1.download_button(
    "Download PDF (.pdf)",
    data=pdf_bytes,
    file_name=f"supplypulse_brief_{scenario}.pdf",
    mime="application/pdf",
    type="primary",
    use_container_width=True,
)
d2.download_button(
    "Download Styled HTML (.html)",
    data=html_text,
    file_name=f"supplypulse_brief_{scenario}.html",
    mime="text/html",
    use_container_width=True,
)
d3.download_button(
    "Download Markdown (.md)",
    data=md_text,
    file_name=f"supplypulse_brief_{scenario}.md",
    mime="text/markdown",
    use_container_width=True,
)
d4.download_button(
    "Download Actions CSV (.csv)",
    data=csv_text,
    file_name=f"supplypulse_actions_{scenario}.csv",
    mime="text/csv",
    use_container_width=True,
)

st.subheader("Live Report Preview (Markdown)")
with st.container(border=True):
    st.markdown(md_text)
