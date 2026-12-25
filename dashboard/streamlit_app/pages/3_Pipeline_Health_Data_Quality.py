"""SupplyPulse — Page 4: Pipeline Health & Data Quality."""

from __future__ import annotations

import streamlit as st

from components.db import (
    load_data_freshness,
    load_dlq_summary,
    load_dq_runs,
    load_latest_dq_details,
    load_pipeline_runs,
)
from components.ui import (
    apply_page_style,
    check_query_state,
    render_provenance_banner,
    render_sidebar_controls,
)

st.set_page_config(
    page_title="SupplyPulse — Pipeline Health & DQ",
    page_icon="🛡️",
    layout="wide",
)
apply_page_style()

st.title("Pipeline Health & Data Quality")
render_provenance_banner("Operational telemetry from Airflow (ops.pipeline_runs), GX (ops.dq_*) & DLQ")
render_sidebar_controls()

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
    c1.metric("Recorded Runs (Latest 100)", len(rdf))
    c2.metric("Failed / Retry Records", f"{int((rdf['status'] == 'failed').sum())} / {retries}")
else:
    c1.metric("Recorded Runs", "—")
    c2.metric("Failed / Retry", "—")

if dq_runs_res.ok and not dq_runs_res.empty:
    latest = dq_runs_res.df.iloc[0]
    c3.metric("Latest DQ Blocking Failures", int(latest["blocking_failed"]))
    c4.metric("Latest DQ Warnings", int(latest["warnings_failed"]))
else:
    c3.metric("Latest DQ Blocking Failures", "—")
    c4.metric("Latest DQ Warnings", "—")

st.subheader("Data Freshness & Provenance by Table")
if check_query_state(fresh_res, "data freshness"):
    st.dataframe(fresh_res.df, use_container_width=True, hide_index=True)

col_l, col_r = st.columns([1.3, 1.0])
with col_l:
    st.subheader("Great Expectations Validation Runs (History)")
    if check_query_state(dq_runs_res, "GX validation run history"):
        st.dataframe(
            dq_runs_res.df[
                [
                    "dq_run_id",
                    "bronze_schema",
                    "silver_schema",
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
