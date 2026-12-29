"""SupplyPulse — Page 4: Pipeline Health, Data Quality & Live External API Monitor."""

from __future__ import annotations

import plotly.express as px
import streamlit as st

from components.db import (
    load_data_freshness,
    load_dlq_summary,
    load_dq_runs,
    load_latest_dq_details,
    load_pipeline_runs,
)
from components.live_apis import fetch_fx_rates, fetch_hub_forecast, fetch_hub_marine
from components.ui import (
    apply_page_style,
    check_query_state,
    render_hero,
    render_kpi_card,
    render_provenance_banner,
    render_sidebar_controls,
)

st.set_page_config(
    page_title="SupplyPulse — Pipeline Health & DQ",
    page_icon="🛡️",
    layout="wide",
)
apply_page_style()

render_hero(
    "Pipeline Health, Data Quality & Live API Monitor",
    "Airflow Run Telemetry (ops.pipeline_runs) • Great Expectations Gates (ops.dq_*) • DLQ • Live External API Status",
)
render_provenance_banner("Operational monitoring from PostgreSQL + live health probes on external FREE APIs")
render_sidebar_controls()

# Live external API health probes (15m cached)
st.subheader("Live External API Health Status (REAL)")
fx_res = fetch_fx_rates("USD")
fc_res = fetch_hub_forecast("HUB-MAA")
mr_res = fetch_hub_marine("HUB-MAA")
a1, a2, a3 = st.columns(3)
with a1:
    render_kpi_card(
        "Frankfurter (ECB FX)",
        "ONLINE" if fx_res.ok else "OFFLINE",
        f"As of {fx_res.payload.get('as_of_date', '')} • {fx_res.fetched_at}" if fx_res.ok else (fx_res.error or "Error"),
        "#10b981" if fx_res.ok else "#ef4444",
    )
with a2:
    render_kpi_card(
        "Open-Meteo Forecast",
        "ONLINE" if fc_res.ok else "OFFLINE",
        f"HUB-MAA 7-day • {fc_res.fetched_at}" if fc_res.ok else (fc_res.error or "Error"),
        "#10b981" if fc_res.ok else "#ef4444",
    )
with a3:
    render_kpi_card(
        "Open-Meteo Marine",
        "ONLINE" if mr_res.ok else "OFFLINE",
        f"HUB-MAA wave {mr_res.payload.get('wave_height_m')}m • {mr_res.fetched_at}" if mr_res.ok else (mr_res.error or "Error"),
        "#10b981" if mr_res.ok else "#ef4444",
    )

runs_res = load_pipeline_runs(limit=100)
dq_runs_res = load_dq_runs(limit=20)
dq_det_res = load_latest_dq_details()
fresh_res = load_data_freshness()
dlq_res = load_dlq_summary()

# Top summary KPIs
c1, c2, c3, c4 = st.columns(4)
if runs_res.ok and not runs_res.empty:
    rdf = runs_res.df
    retries = int(rdf["notes"].fillna("").str.contains("up_for_retry|try=[2-9]", regex=True).sum())
    with c1:
        render_kpi_card("Recorded Runs", len(rdf), "Latest 100 entries", "#38bdf8")
    with c2:
        render_kpi_card("Failed / Retries", f"{int((rdf['status'] == 'failed').sum())} / {retries}", "Auto-logged callbacks", "#f59e0b")
else:
    with c1:
        render_kpi_card("Recorded Runs", "—", "Unavailable", "#64748b")
    with c2:
        render_kpi_card("Failed / Retries", "—", "Unavailable", "#64748b")

if dq_runs_res.ok and not dq_runs_res.empty:
    latest = dq_runs_res.df.iloc[0]
    with c3:
        render_kpi_card(
            "DQ Blocking Failures",
            int(latest["blocking_failed"]),
            f"Run: {latest['dq_run_id']}",
            "#ef4444" if int(latest["blocking_failed"]) > 0 else "#10b981",
        )
    with c4:
        render_kpi_card(
            "DQ Warnings",
            int(latest["warnings_failed"]),
            f"{latest['passed_checks']}/{latest['total_checks']} passed",
            "#f59e0b" if int(latest["warnings_failed"]) > 0 else "#10b981",
        )
else:
    with c3:
        render_kpi_card("DQ Blocking Failures", "—", "Unavailable", "#64748b")
    with c4:
        render_kpi_card("DQ Warnings", "—", "Unavailable", "#64748b")

st.subheader("Data Freshness & Provenance by Table")
if check_query_state(fresh_res, "data freshness"):
    st.dataframe(fresh_res.df, use_container_width=True, hide_index=True)

col_l, col_r = st.columns([1.3, 1.0])
with col_l:
    st.subheader("Great Expectations Validation Runs (History)")
    if check_query_state(dq_runs_res, "GX validation run history"):
        dq_df = dq_runs_res.df.copy()
        dq_df["pass_rate_pct"] = (100.0 * dq_df["passed_checks"] / dq_df["total_checks"].clip(lower=1)).round(1)
        fig_dq = px.line(
            dq_df.sort_values("started_at"),
            x="started_at",
            y="pass_rate_pct",
            markers=True,
            range_y=[0, 105],
            title="GX Pass Rate History (%)",
            labels={"pass_rate_pct": "Pass Rate (%)", "started_at": "Run Time (UTC)"},
        )
        fig_dq.update_layout(height=230, margin=dict(l=10, r=10, t=35, b=10))
        st.plotly_chart(fig_dq, use_container_width=True)
        st.dataframe(
            dq_df[
                [
                    "dq_run_id",
                    "overall_status",
                    "passed_checks",
                    "total_checks",
                    "blocking_failed",
                    "warnings_failed",
                    "started_at",
                ]
            ],
            use_container_width=True,
            hide_index=True,
        )

with col_r:
    st.subheader("Dead-Letter Queue (DLQ) Summary")
    if check_query_state(dlq_res, "DLQ summary"):
        st.dataframe(dlq_res.df, use_container_width=True, hide_index=True)
    if runs_res.ok and not runs_res.empty:
        s_counts = runs_res.df.groupby(["layer", "status"], as_index=False).size()
        fig_runs = px.bar(
            s_counts,
            x="layer",
            y="size",
            color="status",
            title="Recent Run Outcomes by Pipeline Layer",
            color_discrete_map={"success": "#10b981", "failed": "#ef4444", "running": "#38bdf8"},
        )
        fig_runs.update_layout(height=250, margin=dict(l=10, r=10, t=35, b=10))
        st.plotly_chart(fig_runs, use_container_width=True)

st.subheader("Latest GX Check Details (Blocking Failures & Warnings First)")
if check_query_state(dq_det_res, "latest GX check details"):
    ddf = dq_det_res.df
    only_issues = st.checkbox("Show only non-passing checks (failures & warnings)", value=True)
    shown = ddf[~ddf["success"]] if only_issues else ddf
    if shown.empty:
        st.success("All checks in the latest validation run passed.")
    else:
        st.dataframe(
            shown[
                [
                    "layer",
                    "table_name",
                    "expectation_type",
                    "column_name",
                    "severity",
                    "success",
                    "observed_value",
                    "unexpected_count",
                    "details",
                ]
            ],
            use_container_width=True,
            hide_index=True,
        )

st.subheader("Airflow & Pipeline Execution History (Retries & Recovery)")
if check_query_state(runs_res, "pipeline execution history"):
    status_filter = st.multiselect(
        "Filter Status",
        options=sorted(runs_res.df["status"].unique()),
        default=sorted(runs_res.df["status"].unique()),
    )
    filtered = runs_res.df[runs_res.df["status"].isin(status_filter)]
    st.dataframe(
        filtered[["dag_id", "task_id", "layer", "status", "rows_read", "rows_written", "rows_dlq", "started_at", "notes"]],
        use_container_width=True,
        hide_index=True,
    )
