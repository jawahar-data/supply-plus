"""SupplyPulse — Page 6: Prescriptive Recommendations, Live APIs & Inter-Hub Trade Desk."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import pydeck as pdk
import streamlit as st

from components.analytics import (
    generate_recommendations,
    parse_trade_orders_json,
    serialize_trade_orders,
    simulate_hub_transfer,
)
from components.db import (
    load_disruption_risk,
    load_inventory,
    load_shipments,
    load_warehouse_events,
)
from components.live_apis import (
    HUB_BY_ID,
    HUB_CATALOG,
    fetch_all_coastal_marine_df,
    fetch_fx_history,
    fetch_fx_rates,
    fetch_hub_forecast,
)
from components.reports import build_csv_bundle
from components.ui import (
    apply_page_style,
    check_query_state,
    render_fx_market_chart,
    render_fx_strip,
    render_hero,
    render_kpi_card,
    render_provenance_banner,
    render_sidebar_controls,
)

st.set_page_config(
    page_title="SupplyPulse — Recommendations & Trade Desk",
    page_icon="⚡",
    layout="wide",
)
apply_page_style()

render_hero(
    "Recommendations, Live APIs & Trade Desk",
    "Prescriptive Action Engine • Open-Meteo 7-Day Forecast & Marine Waves • Live ECB FX • Inter-Hub Goods Rebalancing",
)
render_provenance_banner("External forecast/marine/FX APIs are REAL; actions & trade cost models are SIMULATED")

scenario = render_sidebar_controls()
if "trade_orders" not in st.session_state:
    st.session_state["trade_orders"] = []

fx_res = fetch_fx_rates("USD")
fx_rates = fx_res.payload.get("rates") if fx_res.ok else None
render_fx_strip(fx_rates, as_of=fx_res.payload.get("as_of_date", "") if fx_res.ok else "", error=fx_res.error)

risk_res = load_disruption_risk(scenario)
inv_res = load_inventory(scenario)
ship_res = load_shipments(scenario)
wh_res = load_warehouse_events(scenario)

tab_recs, tab_market, tab_live, tab_trade = st.tabs(
    ["Prescriptive Recommendations", "Live FX Market Chart", "Live External APIs (REAL)", "Inter-Hub Trade Simulator"]
)

# ------------------------------------------------------------------
# TAB 1: Prescriptive Recommendations
# ------------------------------------------------------------------
with tab_recs:
    if not check_query_state(risk_res, "Gold disruption-risk outcomes"):
        st.info("Load Gold data to generate stat-based recommendations.")
    else:
        with st.spinner("Loading live coastal marine conditions for recommendations..."):
            marine_df = fetch_all_coastal_marine_df()

        recs_df = generate_recommendations(
            risk_res.df,
            inv_df=inv_res.df if inv_res.ok else None,
            ship_df=ship_res.df if ship_res.ok else None,
            wh_df=wh_res.df if wh_res.ok else None,
            marine_df=marine_df,
        )

        if recs_df.empty:
            st.success("No disruption actions triggered under the current filter.")
        else:
            k1, k2, k3, k4 = st.columns(4)
            with k1:
                render_kpi_card("Total Actions", len(recs_df), "Deterministic rule outputs", "#38bdf8")
            with k2:
                render_kpi_card("CRITICAL", int((recs_df["priority"] == "CRITICAL").sum()), "Immediate switch/expedite", "#cc2936")
            with k3:
                render_kpi_card("HIGH", int((recs_df["priority"] == "HIGH").sum()), "48h mitigation window", "#e66c2c")
            with k4:
                render_kpi_card("Categories", recs_df["category"].nunique(), "Supplier, inv, ship, wh, wx", "#10b981")

            f1, f2 = st.columns(2)
            prio_filter = f1.multiselect("Filter Priority", ["CRITICAL", "HIGH", "MODERATE", "LOW"], default=["CRITICAL", "HIGH", "MODERATE"])
            cat_filter = f2.multiselect("Filter Category", sorted(recs_df["category"].unique()), default=sorted(recs_df["category"].unique()))
            filtered = recs_df[recs_df["priority"].isin(prio_filter) & recs_df["category"].isin(cat_filter)]

            st.dataframe(filtered, use_container_width=True, hide_index=True, height=380)
            st.download_button(
                "Download Recommendations CSV",
                data=build_csv_bundle(filtered),
                file_name=f"supplypulse_recommendations_{scenario}.csv",
                mime="text/csv",
            )

# ------------------------------------------------------------------
# TAB 2: Stock-Style Live FX Market Chart (REAL ECB Historical Series)
# ------------------------------------------------------------------
with tab_market:
    st.subheader("Live APAC Trade FX Market Terminal (REAL — Frankfurter / ECB)")
    st.caption("Official daily ECB closing rates with SMA 7 / SMA 20 moving averages, High/Low levels, and daily % change strip.")

    mc1, mc2, mc3 = st.columns([1.0, 1.0, 0.6])
    pair_sym = mc1.selectbox("Currency Pair (vs USD)", options=["INR", "JPY", "SGD", "MYR", "EUR"], index=0, format_func=lambda s: f"USD / {s}")
    range_map = {"1M (30d)": 30, "3M (90d)": 90, "6M (180d)": 180, "1Y (365d)": 365}
    range_label = mc2.selectbox("Timeframe", options=list(range_map.keys()), index=1)
    with mc3:
        st.write("")
        if st.button("Refresh Chart", use_container_width=True):
            fetch_fx_history.clear()
            st.rerun()

    hist_res = fetch_fx_history(base="USD", symbol=pair_sym, days=range_map[range_label])
    if not hist_res.ok:
        st.warning(f"Historical FX API unavailable: `{hist_res.error}`")
    else:
        hdf = pd.DataFrame(hist_res.payload["rows"])
        latest = float(hdf["rate"].iloc[-1])
        prev = float(hdf["rate"].iloc[-2]) if len(hdf) >= 2 else latest
        first = float(hdf["rate"].iloc[0])
        day_pct = ((latest - prev) / prev * 100.0) if prev else 0.0
        per_pct = ((latest - first) / first * 100.0) if first else 0.0
        hi = float(hdf["rate"].max())
        lo = float(hdf["rate"].min())
        sma7 = float(hdf["rate"].tail(7).mean())
        sma20 = float(hdf["rate"].tail(20).mean())
        trend_lbl = "USD Rising" if sma7 > sma20 else ("USD Easing" if sma7 < sma20 else "Neutral")

        mk1, mk2, mk3, mk4 = st.columns(4)
        with mk1:
            render_kpi_card(f"USD/{pair_sym} Latest", f"{latest:.4f}", f"1D: {day_pct:+.2f}% • {hdf['date'].iloc[-1]}", "#22c55e" if per_pct >= 0 else "#ef4444")
        with mk2:
            render_kpi_card(f"{range_label} Change", f"{per_pct:+.2f}%", f"From {first:.4f}", "#22c55e" if per_pct >= 0 else "#ef4444")
        with mk3:
            render_kpi_card("Period High / Low", f"{hi:.2f} / {lo:.2f}", f"{len(hdf)} trading days", "#38bdf8")
        with mk4:
            render_kpi_card("SMA Trend Signal", trend_lbl, f"SMA7 {sma7:.2f} vs SMA20 {sma20:.2f}", "#f59e0b")

        st.plotly_chart(render_fx_market_chart(hdf, f"USD/{pair_sym}"), use_container_width=True)

        impact = (
            f"Importing USD-priced semiconductors/ECUs into **{pair_sym}** hubs is **more expensive** vs {range_label} ago (+{per_pct:.2f}%)."
            if per_pct > 0.25
            else (
                f"Importing USD-priced semiconductors/ECUs into **{pair_sym}** hubs is **slightly cheaper** vs {range_label} ago ({per_pct:.2f}%)."
                if per_pct < -0.25
                else f"USD/{pair_sym} traded largely **flat** over {range_label} ({per_pct:+.2f}%)."
            )
        )
        st.info(f"**Supply-Chain Trade Impact:** {impact} *(Source: `Frankfurter / ECB`, origin=`real`, fetched `{hist_res.fetched_at}`)*")

# ------------------------------------------------------------------
# TAB 3: Live External APIs (REAL, zero API key)
# ------------------------------------------------------------------
with tab_live:
    col_btn, col_info = st.columns([0.35, 0.65])
    with col_btn:
        if st.button("Fetch Live APIs Now", use_container_width=True):
            fetch_fx_rates.clear()
            fetch_hub_forecast.clear()
            st.rerun()
    with col_info:
        st.caption("Sources: Open-Meteo Forecast API, Open-Meteo Marine API, and Frankfurter (ECB FX) — all free, no API key, 15-min cache.")

    st.subheader("1. 7-Day Real Weather Forecast (Open-Meteo)")
    hub_pick = st.selectbox(
        "Select Logistics Hub for 7-Day Forecast",
        options=[h["location_id"] for h in HUB_CATALOG],
        format_func=lambda lid: f"{lid} — {HUB_BY_ID[lid]['city']}, {HUB_BY_ID[lid]['country']}",
    )
    fc_res = fetch_hub_forecast(hub_pick)
    if fc_res.ok:
        fdf = pd.DataFrame(fc_res.payload["rows"])
        fc1, fc2 = st.columns([1.25, 1.0])
        with fc1:
            fig_fc = px.line(
                fdf,
                x="date",
                y=["wind_gust_max_kmh", "precip_sum_mm", "temp_max_c"],
                markers=True,
                title=f"7-Day Forecast Outlook — {hub_pick} ({HUB_BY_ID[hub_pick]['city']}) [REAL]",
                labels={"value": "Value (km/h, mm, °C)", "variable": "Metric"},
            )
            fig_fc.update_layout(height=320, margin=dict(l=10, r=10, t=40, b=10))
            st.plotly_chart(fig_fc, use_container_width=True)
        with fc2:
            st.dataframe(fdf, use_container_width=True, hide_index=True, height=320)
        st.caption(f"Fetched UTC: `{fc_res.fetched_at}` | Source: `{fc_res.source}` | origin=`real`")
    else:
        st.warning(f"Forecast API unavailable: `{fc_res.error}`")

    st.subheader("2. Real Coastal Port Wave & Swell Conditions (Open-Meteo Marine)")
    marine_df = fetch_all_coastal_marine_df()
    st.dataframe(marine_df, use_container_width=True, hide_index=True)

    st.subheader("3. Live FX Rates (Frankfurter / ECB)")
    if fx_res.ok:
        fx_rows = [{"Currency Pair": f"USD/{k}", "Rate": v} for k, v in sorted(fx_res.payload["rates"].items())]
        st.dataframe(pd.DataFrame(fx_rows), use_container_width=True, hide_index=True)
        st.caption(f"As of: `{fx_res.payload.get('as_of_date')}` | {fx_res.payload.get('note')}")
    else:
        st.warning(f"FX API unavailable: `{fx_res.error}`")

# ------------------------------------------------------------------
# TAB 3: Inter-Hub Goods Trade & Rebalancing Simulator + JSON Import/Export
# ------------------------------------------------------------------
with tab_trade:
    st.subheader("Simulate Inter-Hub Automotive Electronics Transfer")
    st.caption(
        "Read-only database remains protected — simulated transfer orders live in your session and can be "
        "exported/re-imported as JSON anytime."
    )

    # Derive SKU catalog from live Gold inventory when available
    sku_options: list[tuple[str, str]] = [
        ("SKU-MCU-001", "semiconductor"),
        ("SKU-SEN-002", "sensor"),
        ("SKU-ECU-003", "ecu"),
    ]
    inv_df = inv_res.df if (inv_res.ok and not inv_res.empty) else pd.DataFrame()
    if not inv_df.empty:
        uniq = inv_df[["sku_id", "product_category"]].drop_duplicates().sort_values("sku_id")
        sku_options = [(str(r["sku_id"]), str(r["product_category"])) for _, r in uniq.iterrows()]

    t1, t2, t3, t4, t5 = st.columns([1.2, 1.0, 1.0, 0.8, 0.8])
    sku_idx = t1.selectbox(
        "SKU (Goods)",
        options=list(range(len(sku_options))),
        format_func=lambda i: f"{sku_options[i][0]} ({sku_options[i][1]})",
    )
    sku_id, prod_cat = sku_options[sku_idx]
    hub_ids = [h["location_id"] for h in HUB_CATALOG]
    src_id = t2.selectbox("Source Hub (Supply)", options=hub_ids, index=5, format_func=lambda l: f"{l} — {HUB_BY_ID[l]['city']}")
    dst_id = t3.selectbox("Destination Hub (Shortage)", options=hub_ids, index=0, format_func=lambda l: f"{l} — {HUB_BY_ID[l]['city']}")
    qty = int(t4.number_input("Quantity (units)", min_value=10, max_value=50000, value=500, step=50))
    mode = t5.selectbox("Mode", options=["air", "sea"])

    if src_id == dst_id:
        st.warning("Pick two different hubs to compute a transfer quote.")
    else:
        src_dos = src_avail = dst_dos = dst_avail = dst_risk = None
        if not inv_df.empty:
            s_match = inv_df[(inv_df["location_id"] == src_id) & (inv_df["sku_id"] == sku_id)]
            d_match = inv_df[(inv_df["location_id"] == dst_id) & (inv_df["sku_id"] == sku_id)]
            if not s_match.empty:
                src_dos = float(s_match.iloc[0]["days_of_supply"])
                src_avail = int(s_match.iloc[0]["available_qty"])
            if not d_match.empty:
                dst_dos = float(d_match.iloc[0]["days_of_supply"])
                dst_avail = int(d_match.iloc[0]["available_qty"])
        if risk_res.ok and not risk_res.empty:
            rm = risk_res.df[risk_res.df["location_id"] == dst_id]
            if not rm.empty:
                dst_risk = float(rm["risk_score"].max())

        quote = simulate_hub_transfer(
            sku_id=sku_id,
            product_category=prod_cat,
            source_hub=HUB_BY_ID[src_id],
            dest_hub=HUB_BY_ID[dst_id],
            quantity=qty,
            mode=mode,
            src_days_of_supply=src_dos,
            dest_days_of_supply=dst_dos,
            src_available_qty=src_avail,
            dest_available_qty=dst_avail,
            dest_risk_score=dst_risk,
            fx_rates=fx_rates,
        )

        q1, q2, q3, q4 = st.columns(4)
        with q1:
            render_kpi_card("Distance / ETA", f"{quote['distance_km']:,.0f} km", f"{quote['mode'].upper()} • {quote['eta_days']} days ({quote['eta_hours']}h)", "#38bdf8")
        with q2:
            render_kpi_card("Est. Total (USD)", f"${quote['total_landed_usd_sim']:,.2f}", f"Goods ${quote['goods_value_usd_sim']:,.0f} + Freight ${quote['freight_cost_usd_sim']:,.0f}", "#f59e0b")
        with q3:
            local_val = (
                f"{quote['dest_currency']} {quote['total_landed_local']:,.0f}"
                if quote["total_landed_local"] is not None
                else f"{quote['dest_currency']} N/A"
            )
            sub_fx = f"Real FX: {quote['fx_rate_real']:.4f}" if quote["fx_rate_real"] else "Not in ECB feed"
            render_kpi_card("Dest. Local Currency", local_val, sub_fx, "#10b981")
        with q4:
            dos_txt = f"{quote['dest_dos_before']}d → {quote['dest_dos_after']}d" if quote["dest_dos_after"] is not None else "Est. +buffer"
            risk_txt = f"Est. risk -{quote['est_dest_risk_reduction_sim']} pts" if quote["est_dest_risk_reduction_sim"] is not None else "Simulated quote"
            render_kpi_card("Dest. Supply Relief", dos_txt, risk_txt, "#a855f7")

        # PyDeck ArcLayer route preview
        arc_data = pd.DataFrame(
            [
                {
                    "src_lat": HUB_BY_ID[src_id]["lat"],
                    "src_lon": HUB_BY_ID[src_id]["lon"],
                    "dst_lat": HUB_BY_ID[dst_id]["lat"],
                    "dst_lon": HUB_BY_ID[dst_id]["lon"],
                    "label": f"{src_id} → {dst_id} ({mode.upper()}, {qty} units)",
                }
            ]
        )
        arc_layer = pdk.Layer(
            "ArcLayer",
            data=arc_data,
            get_source_position="[src_lon, src_lat]",
            get_target_position="[dst_lon, dst_lat]",
            get_source_color=[46, 173, 106, 230],
            get_target_color=[239, 68, 68, 230],
            get_width=5,
            pickable=True,
        )
        pts_data = pd.DataFrame(
            [
                {"lat": HUB_BY_ID[src_id]["lat"], "lon": HUB_BY_ID[src_id]["lon"], "color": [46, 173, 106, 240], "name": f"SRC: {src_id}"},
                {"lat": HUB_BY_ID[dst_id]["lat"], "lon": HUB_BY_ID[dst_id]["lon"], "color": [239, 68, 68, 240], "name": f"DST: {dst_id}"},
            ]
        )
        pt_layer = pdk.Layer(
            "ScatterplotLayer",
            data=pts_data,
            get_position="[lon, lat]",
            get_fill_color="color",
            get_radius=95000,
            pickable=True,
        )
        mid_lat = (HUB_BY_ID[src_id]["lat"] + HUB_BY_ID[dst_id]["lat"]) / 2
        mid_lon = (HUB_BY_ID[src_id]["lon"] + HUB_BY_ID[dst_id]["lon"]) / 2
        st.pydeck_chart(
            pdk.Deck(
                layers=[arc_layer, pt_layer],
                initial_view_state=pdk.ViewState(latitude=mid_lat, longitude=mid_lon, zoom=3.1, pitch=28),
                map_style="light",
            )
        )

        if st.button("Add Simulated Trade Order to Queue", type="primary"):
            st.session_state["trade_orders"].append(quote)
            st.success(f"Added `{quote['order_id']}` ({src_id} → {dst_id}, {qty} × {sku_id}) to queue.")

    st.divider()
    st.subheader("Simulated Trade Order Queue (JSON Export / Import)")
    orders = st.session_state["trade_orders"]
    if orders:
        st.dataframe(
            pd.DataFrame(orders)[
                ["order_id", "sku_id", "source_hub", "dest_hub", "quantity", "mode", "eta_days", "total_landed_usd_sim", "dest_currency", "total_landed_local", "provenance"]
            ],
            use_container_width=True,
            hide_index=True,
        )
        b1, b2, b3 = st.columns(3)
        b1.download_button(
            "Export Orders JSON",
            data=serialize_trade_orders(orders),
            file_name="supplypulse_trade_orders.json",
            mime="application/json",
            use_container_width=True,
        )
        b2.download_button(
            "Export Orders CSV",
            data=pd.DataFrame(orders).to_csv(index=False),
            file_name="supplypulse_trade_orders.csv",
            mime="text/csv",
            use_container_width=True,
        )
        if b3.button("Clear Order Queue", use_container_width=True):
            st.session_state["trade_orders"] = []
            st.rerun()
    else:
        st.info("No simulated trade orders queued yet. Build one above or import a saved JSON plan below.")

    uploaded = st.file_uploader("Import Saved Trade Orders JSON (`supplypulse.trade_orders.v1`)", type=["json"])
    if uploaded is not None:
        try:
            loaded = parse_trade_orders_json(uploaded.read().decode("utf-8"))
            if st.button(f"Load {len(loaded)} Order(s) into Queue"):
                st.session_state["trade_orders"] = loaded
                st.success(f"Loaded {len(loaded)} simulated trade order(s) from JSON.")
                st.rerun()
        except Exception as exc:
            st.error(f"Invalid trade orders JSON: `{exc}`")
