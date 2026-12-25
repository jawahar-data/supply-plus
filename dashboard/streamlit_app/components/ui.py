"""Shared visual styling, provenance banners, and graceful empty/error helpers."""

from __future__ import annotations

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
        .block-container { padding-top: 1.4rem; padding-bottom: 2rem; }
        .provenance-banner {
            background: linear-gradient(90deg, #0f2537 0%, #173a56 100%);
            color: #eaf2f8;
            border-left: 4px solid #38bdf8;
            padding: 0.65rem 0.95rem;
            border-radius: 6px;
            font-size: 0.88rem;
            margin-bottom: 1rem;
        }
        .badge-real {
            display: inline-block; background: #14532d; color: #bbf7d0;
            padding: 0.1rem 0.45rem; border-radius: 4px; font-weight: 600; font-size: 0.78rem;
        }
        .badge-sim {
            display: inline-block; background: #78350f; color: #fde68a;
            padding: 0.1rem 0.45rem; border-radius: 4px; font-weight: 600; font-size: 0.78rem;
        }
        .badge-esc {
            display: inline-block; background: #7f1d1d; color: #fecaca;
            padding: 0.1rem 0.45rem; border-radius: 4px; font-weight: 600; font-size: 0.78rem;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


def render_provenance_banner(page_context: str = "") -> None:
    note = f" — <em>{page_context}</em>" if page_context else ""
    st.markdown(
        f"""
        <div class="provenance-banner">
            <strong>Data Provenance Notice{note}:</strong>&nbsp;
            <span class="badge-real">REAL</span> Weather observations come from Open-Meteo across 10 India/APAC hubs.&nbsp;
            <span class="badge-sim">SIMULATED</span> Shipments, inventory, supplier &amp; warehouse events, and composite disruption-risk outcomes are synthetic automotive-electronics scenario data — <strong>never real business disruptions</strong>.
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
            help="Filter simulated supply-chain scenarios. Real Open-Meteo weather is shared by date and hub.",
        )
        if st.button("Refresh Data (Clear Cache)", use_container_width=True):
            st.cache_data.clear()
            st.rerun()
        st.divider()
        st.caption("DB Mode: Read-only (`supplypulse_reader`)")
        st.caption("Cache TTL: 30s | Domain: Automotive Electronics")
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
