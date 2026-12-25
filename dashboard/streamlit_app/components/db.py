"""Read-only PostgreSQL query layer with caching and graceful error/empty handling.

Uses the least-privilege `supplypulse_reader` role and sets
`default_transaction_read_only=on` on every connection.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any

import pandas as pd
import psycopg2
import streamlit as st


@dataclass(frozen=True)
class QueryResult:
    df: pd.DataFrame
    error: str | None = None

    @property
    def ok(self) -> bool:
        return self.error is None

    @property
    def empty(self) -> bool:
        return self.error is None and self.df.empty


def get_db_dsn() -> str:
    host = os.environ.get("POSTGRES_HOST", "localhost")
    port = os.environ.get("POSTGRES_PORT", "5432")
    db = os.environ.get("POSTGRES_DB", "supplypulse")
    user = os.environ.get("DASHBOARD_DB_USER", "supplypulse_reader")
    password = os.environ.get("DASHBOARD_DB_PASSWORD", "supplypulse_readonly_local")
    return (
        f"host={host} port={port} dbname={db} user={user} password={password} "
        "connect_timeout=4 options='-c default_transaction_read_only=on'"
    )


def run_readonly_query(sql: str, params: tuple[Any, ...] | None = None) -> QueryResult:
    """Execute a read-only SQL query and return a DataFrame or graceful error."""
    try:
        with psycopg2.connect(get_db_dsn()) as conn:
            conn.set_session(readonly=True, autocommit=True)
            df = pd.read_sql_query(sql, conn, params=params)
        return QueryResult(df=df)
    except Exception as exc:
        return QueryResult(df=pd.DataFrame(), error=f"{type(exc).__name__}: {exc}")


@st.cache_data(ttl=30, show_spinner=False)
def load_disruption_risk(scenario: str | None = None) -> QueryResult:
    sql = """
        SELECT
            f.disruption_risk_key,
            f.location_id,
            h.hub_name,
            h.city,
            h.country,
            h.hub_type,
            h.lat,
            h.lon,
            f.event_date,
            f.scenario,
            f.weather_severity_score,
            f.shipment_delay_score,
            f.inventory_shortage_score,
            f.supplier_disruption_score,
            f.warehouse_congestion_score,
            f.risk_score,
            f.risk_category,
            f.critical_supplier_escalation,
            f.operational_priority,
            f.escalation_reason,
            f.primary_driver,
            f.contributing_factors,
            f.weather_data_status,
            f.is_simulated_outcome,
            f.provenance_summary,
            f.scored_at
        FROM gold.fact_disruption_risk f
        JOIN gold.dim_hub h ON f.hub_key = h.hub_key
    """
    params: tuple[Any, ...] | None = None
    if scenario and scenario != "ALL":
        sql += " WHERE f.scenario = %s"
        params = (scenario,)
    sql += " ORDER BY f.event_date DESC, f.risk_score DESC, f.location_id;"
    return run_readonly_query(sql, params)


@st.cache_data(ttl=30, show_spinner=False)
def load_shipments(scenario: str | None = None) -> QueryResult:
    sql = """
        SELECT
            s.shipment_id,
            s.route_id,
            s.origin_location_id,
            s.dest_location_id,
            s.nearest_location_id,
            s.nearest_hub_distance_km,
            s.supplier_id,
            s.warehouse_id,
            s.sku_id,
            p.category AS product_category,
            p.criticality,
            s.scenario,
            s.quantity,
            s.event_type,
            s.carrier,
            s.delay_minutes,
            s.is_sla_breached,
            s.event_ts,
            s.data_origin
        FROM gold.fact_shipments s
        JOIN gold.dim_product p ON s.product_key = p.product_key
    """
    params: tuple[Any, ...] | None = None
    if scenario and scenario != "ALL":
        sql += " WHERE s.scenario = %s"
        params = (scenario,)
    sql += " ORDER BY s.event_ts DESC, s.delay_minutes DESC;"
    return run_readonly_query(sql, params)


@st.cache_data(ttl=30, show_spinner=False)
def load_inventory(scenario: str | None = None) -> QueryResult:
    sql = """
        SELECT
            i.warehouse_id,
            i.location_id,
            h.city,
            i.sku_id,
            p.product_name,
            p.category AS product_category,
            p.criticality,
            i.scenario,
            i.on_hand_qty,
            i.reserved_qty,
            i.available_qty,
            i.reorder_point,
            i.safety_stock,
            i.days_of_supply,
            i.is_below_safety_stock,
            i.is_below_reorder_point,
            i.snapshot_ts,
            i.data_origin
        FROM gold.fact_inventory i
        JOIN gold.dim_hub h ON i.hub_key = h.hub_key
        JOIN gold.dim_product p ON i.product_key = p.product_key
    """
    params: tuple[Any, ...] | None = None
    if scenario and scenario != "ALL":
        sql += " WHERE i.scenario = %s"
        params = (scenario,)
    sql += " ORDER BY i.days_of_supply ASC, i.location_id;"
    return run_readonly_query(sql, params)


@st.cache_data(ttl=30, show_spinner=False)
def load_warehouse_events(scenario: str | None = None) -> QueryResult:
    sql = """
        SELECT
            warehouse_id,
            location_id,
            hub_name,
            scenario,
            event_type,
            throughput_pct,
            dock_utilization_pct,
            status,
            event_ts,
            data_origin
        FROM silver.warehouse_events
    """
    params: tuple[Any, ...] | None = None
    if scenario and scenario != "ALL":
        sql += " WHERE scenario = %s"
        params = (scenario,)
    sql += " ORDER BY event_ts DESC, throughput_pct ASC;"
    return run_readonly_query(sql, params)


@st.cache_data(ttl=30, show_spinner=False)
def load_latest_weather() -> QueryResult:
    sql = """
        SELECT DISTINCT ON (location_id)
            location_id,
            hub_name,
            country,
            temp_c,
            relative_humidity_pct,
            wind_speed_kmh,
            wind_gust_kmh,
            precip_mm,
            pressure_msl_hpa,
            severity_hint,
            observed_at,
            data_origin
        FROM gold.fact_weather
        ORDER BY location_id, observed_at DESC;
    """
    return run_readonly_query(sql)


@st.cache_data(ttl=30, show_spinner=False)
def load_pipeline_runs(limit: int = 80) -> QueryResult:
    sql = """
        SELECT
            run_id,
            dag_id,
            task_id,
            layer,
            started_at,
            ended_at,
            status,
            rows_read,
            rows_written,
            rows_dlq,
            dq_passed,
            notes
        FROM ops.pipeline_runs
        ORDER BY started_at DESC
        LIMIT %s;
    """
    return run_readonly_query(sql, (limit,))


@st.cache_data(ttl=30, show_spinner=False)
def load_dq_runs(limit: int = 20) -> QueryResult:
    sql = """
        SELECT
            dq_run_id,
            bronze_schema,
            silver_schema,
            started_at,
            ended_at,
            overall_status,
            total_checks,
            passed_checks,
            blocking_failed,
            warnings_failed,
            notes
        FROM ops.dq_runs
        ORDER BY started_at DESC
        LIMIT %s;
    """
    return run_readonly_query(sql, (limit,))


@st.cache_data(ttl=30, show_spinner=False)
def load_latest_dq_details() -> QueryResult:
    sql = """
        SELECT
            r.dq_run_id,
            r.suite_name,
            r.layer,
            r.table_name,
            r.check_engine,
            r.expectation_type,
            r.column_name,
            r.severity,
            r.success,
            r.observed_value,
            r.unexpected_count,
            r.details,
            r.checked_at
        FROM ops.dq_validation_results r
        WHERE r.dq_run_id = (
            SELECT dq_run_id FROM ops.dq_runs ORDER BY started_at DESC LIMIT 1
        )
        ORDER BY r.success ASC, r.severity ASC, r.layer, r.table_name;
    """
    return run_readonly_query(sql)


@st.cache_data(ttl=30, show_spinner=False)
def load_data_freshness() -> QueryResult:
    sql = """
        SELECT 'silver.weather_observations' AS table_name, 'real' AS data_origin,
               COUNT(*) AS row_count, MAX(observed_at) AS latest_event_ts, MAX(ingested_at) AS latest_ingested_at
        FROM silver.weather_observations
        UNION ALL
        SELECT 'silver.shipment_events', 'simulated',
               COUNT(*), MAX(event_ts), MAX(ingested_at)
        FROM silver.shipment_events
        UNION ALL
        SELECT 'silver.inventory_snapshots', 'simulated',
               COUNT(*), MAX(snapshot_ts), MAX(ingested_at)
        FROM silver.inventory_snapshots
        UNION ALL
        SELECT 'silver.supplier_events', 'simulated',
               COUNT(*), MAX(event_ts), MAX(ingested_at)
        FROM silver.supplier_events
        UNION ALL
        SELECT 'silver.warehouse_events', 'simulated',
               COUNT(*), MAX(event_ts), MAX(ingested_at)
        FROM silver.warehouse_events
        UNION ALL
        SELECT 'gold.fact_disruption_risk', 'mixed (real wx + simulated ops)',
               COUNT(*), MAX(scored_at), MAX(scored_at)
        FROM gold.fact_disruption_risk;
    """
    return run_readonly_query(sql)


@st.cache_data(ttl=30, show_spinner=False)
def load_dlq_summary() -> QueryResult:
    sql = """
        SELECT source_topic, error_type, data_origin, COUNT(*) AS dlq_count, MAX(failed_at) AS latest_failed_at
        FROM ops.dlq_records
        GROUP BY source_topic, error_type, data_origin
        ORDER BY dlq_count DESC;
    """
    return run_readonly_query(sql)
