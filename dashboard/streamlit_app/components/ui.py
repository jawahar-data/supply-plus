"""Shared visual styling, provenance banners, Plotly visuals, and graceful query helpers."""

from __future__ import annotations

import html
from typing import Any

import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

from components.db import QueryResult

SCENARIO_OPTIONS = ["ALL", "normal", "port_storm", "supplier_halt", "warehouse_congestion"]

PRIORITY_COLORS = {
    "LOW": [46, 173, 106, 210],
    "MODERATE": [240, 173, 78, 220],
    "HIGH": [230, 108, 44, 235],
    "CRITICAL": [204, 41, 54, 245],
}

PRIORITY_HEX = {
    "LOW": "#2ead6a",
    "MODERATE": "#f0ad4e",
    "HIGH": "#e66c2c",
    "CRITICAL": "#cc2936",
}


def apply_page_style() -> None:
    st.markdown(
        """
        <style>
        .block-container { padding-top: 1.25rem; padding-bottom: 2.2rem; }
        .provenance-banner {
            background: linear-gradient(90deg, #0b1e30 0%, #153957 100%);
            color: #eaf2f8;
            border-left: 4px solid #38bdf8;
            padding: 0.65rem 0.95rem;
            border-radius: 8px;
            font-size: 0.86rem;
            margin-bottom: 0.9rem;
            box-shadow: 0 2px 8px rgba(0, 0, 0, 0.14);
        }
        .sp-hero {
            background: linear-gradient(115deg, #0b192c 0%, #123456 58%, #0f4c5c 100%);
            color: #f8fafc;
            border-radius: 12px;
            padding: 1.15rem 1.4rem;
            margin-bottom: 0.85rem;
            border: 1px solid rgba(56, 189, 248, 0.25);
        }
        .sp-hero h1 { margin: 0; font-size: 1.75rem; font-weight: 700; letter-spacing: -0.01em; color: #f8fafc; }
        .sp-hero p { margin: 0.25rem 0 0; font-size: 0.9rem; color: #bae6fd; }
        .sp-kpi-card {
            background: linear-gradient(180deg, #0f1e30 0%, #0b1623 100%);
            border: 1px solid rgba(148, 163, 184, 0.2);
            border-top: 3px solid #38bdf8;
            border-radius: 10px;
            padding: 0.8rem 0.95rem;
            box-shadow: 0 2px 8px rgba(0, 0, 0, 0.15);
            margin-bottom: 0.5rem;
        }
        .sp-kpi-label { font-size: 0.72rem; text-transform: uppercase; letter-spacing: 0.05em; color: #94a3b8; font-weight: 600; }
        .sp-kpi-value { font-size: 1.55rem; font-weight: 700; color: #f8fafc; margin-top: 0.18rem; line-height: 1.2; }
        .sp-kpi-sub { font-size: 0.74rem; color: #94a3b8; margin-top: 0.22rem; }
        .fx-strip {
            display: flex; flex-wrap: wrap; gap: 0.65rem; align-items: center;
            background: rgba(15, 30, 48, 0.85); border: 1px solid rgba(56, 189, 248, 0.25);
            padding: 0.45rem 0.85rem; border-radius: 8px; margin-bottom: 0.9rem;
            font-size: 0.8rem; color: #e2e8f0;
        }
        .fx-pill {
            background: rgba(20, 83, 45, 0.65); border: 1px solid rgba(74, 222, 128, 0.35);
            color: #dcfce7; padding: 0.12rem 0.55rem; border-radius: 999px; font-weight: 600;
        }
        .badge-real {
            display: inline-block; background: #14532d; color: #bbf7d0;
            padding: 0.1rem 0.45rem; border-radius: 4px; font-weight: 600; font-size: 0.76rem;
        }
        .badge-derived {
            display: inline-block; background: #1e3a5f; color: #bae6fd;
            padding: 0.1rem 0.45rem; border-radius: 4px; font-weight: 600; font-size: 0.76rem;
        }
        .badge-sim {
            display: inline-block; background: #78350f; color: #fde68a;
            padding: 0.1rem 0.45rem; border-radius: 4px; font-weight: 600; font-size: 0.76rem;
        }
        .badge-presc {
            display: inline-block; background: #0c4a6e; color: #bae6fd;
            padding: 0.1rem 0.45rem; border-radius: 4px; font-weight: 600; font-size: 0.76rem;
        }
        .badge-esc {
            display: inline-block; background: #7f1d1d; color: #fecaca;
            padding: 0.1rem 0.45rem; border-radius: 4px; font-weight: 600; font-size: 0.76rem;
        }
        .live-dot {
            display: inline-block; width: 8px; height: 8px; border-radius: 50%;
            background: #22c55e; margin-right: 6px; box-shadow: 0 0 8px #22c55e;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


def render_hero(title: str, subtitle: str) -> None:
    st.markdown(
        f"""
        <div class="sp-hero">
            <h1>{html.escape(title)}</h1>
            <p>{html.escape(subtitle)}</p>
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_kpi_card(label: str, value: str | int, sublabel: str = "", accent: str = "#38bdf8") -> None:
    sub_html = f'<div class="sp-kpi-sub">{html.escape(sublabel)}</div>' if sublabel else ""
    st.markdown(
        f"""
        <div class="sp-kpi-card" style="border-top-color:{accent};">
            <div class="sp-kpi-label">{html.escape(label)}</div>
            <div class="sp-kpi-value">{html.escape(str(value))}</div>
            {sub_html}
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_fx_strip(fx_rates: dict[str, float] | None, as_of: str = "", error: str | None = None) -> None:
    if fx_rates:
        pills = "".join(
            f'<span class="fx-pill">USD/{html.escape(k)} {float(v):.2f}</span>'
            for k, v in sorted(fx_rates.items())
        )
        st.markdown(
            f'<div class="fx-strip"><span class="live-dot"></span><strong>Live FX (ECB / Frankfurter &bull; {html.escape(as_of)}):</strong> {pills} <span class="badge-real">REAL</span></div>',
            unsafe_allow_html=True,
        )
    elif error:
        st.caption(f"Live ECB FX strip unavailable right now (`{error}`). Simulated logistics metrics remain active.")


def render_provenance_banner(page_context: str = "") -> None:
    note = f" — <em>{page_context}</em>" if page_context else ""
    st.markdown(
        f"""
        <div class="provenance-banner">
            <strong>Data Provenance Notice{note}:</strong>&nbsp;
            <span class="badge-real">REAL</span> Open-Meteo weather/marine &amp; ECB FX APIs.&nbsp;
            <span class="badge-sim">SIMULATED</span> Shipments, inventory, supplier &amp; warehouse ops, risk outcomes &amp; trade costs.&nbsp;
            <span class="badge-presc">PRESCRIPTIVE</span> Deterministic action rules — <strong>never real business disruptions</strong>.
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_sidebar_controls() -> str:
    with st.sidebar:
        st.markdown("### SupplyPulse Controls")
        scenario = st.selectbox(
            "Scenario Filter (Simulated Ops)",
            options=SCENARIO_OPTIONS,
            index=0,
            help="Filter simulated supply-chain scenarios. Real Open-Meteo weather & FX rates are live/shared.",
        )
        if st.button("Refresh Data (Clear Cache)", use_container_width=True):
            st.cache_data.clear()
            st.rerun()
        st.divider()
        st.caption("DB Mode: Read-only (`supplypulse_reader`)")
        st.caption("Cache: DB 30s | Live APIs 15m")
        st.caption("Domain: Automotive Electronics")
    return scenario


def check_query_state(result: QueryResult, label: str) -> bool:
    """Display graceful error or empty notices. Returns True when result has usable rows."""
    if not result.ok:
        st.error(
            f"Unable to load **{label}** from PostgreSQL (read-only). "
            f"Verify the database is running and accessible.\n\n`{result.error}`"
        )
        return False
    if result.empty:
        st.info(f"No rows available yet for **{label}** with the current filter.")
        return False
    return True


def render_risk_gauge(score: float, priority: str, title: str = "Composite Risk Score") -> go.Figure:
    color = PRIORITY_HEX.get(priority, "#38bdf8")
    fig = go.Figure(
        go.Indicator(
            mode="gauge+number",
            value=float(score),
            number={"suffix": " / 100", "font": {"size": 24}},
            title={"text": f"{title} ({priority})", "font": {"size": 14}},
            gauge={
                "axis": {"range": [0, 100]},
                "bar": {"color": color},
                "steps": [
                    {"range": [0, 25], "color": "rgba(46, 173, 106, 0.22)"},
                    {"range": [25, 50], "color": "rgba(240, 173, 78, 0.22)"},
                    {"range": [50, 75], "color": "rgba(230, 108, 44, 0.22)"},
                    {"range": [75, 100], "color": "rgba(204, 41, 54, 0.25)"},
                ],
            },
        )
    )
    fig.update_layout(height=250, margin=dict(l=20, r=20, t=42, b=10))
    return fig


def render_driver_radar(primary_row: Any, compare_row: Any | None = None) -> go.Figure:
    categories = ["Weather (REAL)", "Shipment Delay", "Inventory Shortage", "Supplier Disr.", "Warehouse Cong."]
    cols = [
        "weather_severity_score",
        "shipment_delay_score",
        "inventory_shortage_score",
        "supplier_disruption_score",
        "warehouse_congestion_score",
    ]
    vals = [float(primary_row[c]) for c in cols] + [float(primary_row[cols[0]])]
    cats = categories + [categories[0]]

    fig = go.Figure()
    fig.add_trace(
        go.Scatterpolar(
            r=vals,
            theta=cats,
            fill="toself",
            name=f"{primary_row['location_id']} ({primary_row['scenario']})",
            line_color="#38bdf8",
        )
    )
    if compare_row is not None:
        cvals = [float(compare_row[c]) for c in cols] + [float(compare_row[cols[0]])]
        fig.add_trace(
            go.Scatterpolar(
                r=cvals,
                theta=cats,
                fill="toself",
                name=f"{compare_row['location_id']} ({compare_row['scenario']})",
                line_color="#f59e0b",
            )
        )
    fig.update_layout(
        polar=dict(radialaxis=dict(visible=True, range=[0, 100])),
        showlegend=True,
        height=320,
        margin=dict(l=35, r=35, t=30, b=20),
    )
    return fig


def render_fx_market_chart(df_hist: Any, pair_label: str) -> go.Figure:
    """Stock-terminal-style interactive FX chart: area line + SMA7/SMA20 + High/Low + daily % bar strip."""
    d = df_hist.copy().sort_values("date")
    d["sma7"] = d["rate"].rolling(7, min_periods=1).mean()
    d["sma20"] = d["rate"].rolling(20, min_periods=1).mean()
    d["pct_chg"] = d["rate"].pct_change().fillna(0.0) * 100.0

    up = float(d["rate"].iloc[-1]) >= float(d["rate"].iloc[0])
    line_color = "#22c55e" if up else "#ef4444"
    fill_color = "rgba(34, 197, 94, 0.14)" if up else "rgba(239, 68, 68, 0.14)"
    bar_colors = ["#22c55e" if v >= 0 else "#ef4444" for v in d["pct_chg"]]

    hi = float(d["rate"].max())
    lo = float(d["rate"].min())

    fig = make_subplots(
        rows=2,
        cols=1,
        shared_xaxes=True,
        vertical_spacing=0.05,
        row_heights=[0.74, 0.26],
        subplot_titles=(f"{pair_label} — Daily ECB Closing Rate [REAL]", "Daily % Change"),
    )
    fig.add_trace(
        go.Scatter(
            x=d["date"],
            y=d["rate"],
            mode="lines",
            name=pair_label,
            line=dict(color=line_color, width=2.4),
            fill="tozeroy",
            fillcolor=fill_color,
            hovertemplate="%{x}<br><b>" + pair_label + ": %{y:.4f}</b><extra></extra>",
        ),
        row=1,
        col=1,
    )
    fig.add_trace(
        go.Scatter(
            x=d["date"],
            y=d["sma7"],
            mode="lines",
            name="SMA 7",
            line=dict(color="#38bdf8", width=1.4, dash="dot"),
            hovertemplate="%{x}<br>SMA 7: %{y:.4f}<extra></extra>",
        ),
        row=1,
        col=1,
    )
    fig.add_trace(
        go.Scatter(
            x=d["date"],
            y=d["sma20"],
            mode="lines",
            name="SMA 20",
            line=dict(color="#f59e0b", width=1.4, dash="dash"),
            hovertemplate="%{x}<br>SMA 20: %{y:.4f}<extra></extra>",
        ),
        row=1,
        col=1,
    )
    fig.add_hline(y=hi, line_dash="dot", line_color="rgba(148,163,184,0.5)", annotation_text=f"High {hi:.4f}", row=1, col=1)
    fig.add_hline(y=lo, line_dash="dot", line_color="rgba(148,163,184,0.5)", annotation_text=f"Low {lo:.4f}", row=1, col=1)

    fig.add_trace(
        go.Bar(
            x=d["date"],
            y=d["pct_chg"],
            name="Daily Δ%",
            marker_color=bar_colors,
            hovertemplate="%{x}<br>Δ: %{y:+.3f}%<extra></extra>",
        ),
        row=2,
        col=1,
    )

    pad = max((hi - lo) * 0.12, hi * 0.002)
    fig.update_yaxes(range=[lo - pad, hi + pad], row=1, col=1)
    fig.update_layout(
        height=490,
        hovermode="x unified",
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
        margin=dict(l=15, r=15, t=60, b=15),
    )
    fig.update_xaxes(rangeslider_visible=False)
    return fig
