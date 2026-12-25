"""Integration & headless AppTest checks for SupplyPulse Phase 7 Streamlit Dashboard."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import psycopg2
import pytest

APP_DIR = Path("/app") if Path("/app/Home.py").exists() else Path(__file__).resolve().parents[2] / "dashboard" / "streamlit_app"
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from components.db import (
    get_db_dsn,
    load_data_freshness,
    load_disruption_risk,
    load_dlq_summary,
    load_dq_runs,
    load_inventory,
    load_latest_dq_details,
    load_latest_weather,
    load_pipeline_runs,
    load_shipments,
    load_warehouse_events,
    run_readonly_query,
)


def test_dashboard_role_is_strictly_readonly() -> None:
    with psycopg2.connect(get_db_dsn()) as conn:
        with conn.cursor() as cur:
            with pytest.raises((psycopg2.errors.ReadOnlySqlTransaction, psycopg2.errors.InsufficientPrivilege)):
                cur.execute(
                    "INSERT INTO ops.pipeline_runs (run_id, layer, status) VALUES ('ro-test', 'test', 'failed');"
                )
            conn.rollback()


def test_metrics_match_postgresql_and_show_escalation_retries_and_dq_failures() -> None:
    risk = load_disruption_risk.__wrapped__("ALL")
    assert risk.ok and not risk.empty
    with psycopg2.connect(get_db_dsn()) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*), COUNT(*) FILTER (WHERE critical_supplier_escalation) FROM gold.fact_disruption_risk;")
            pg_total, pg_esc = cur.fetchone()
    assert len(risk.df) == pg_total
    assert int(risk.df["critical_supplier_escalation"].sum()) == pg_esc
    assert pg_esc >= 1

    # HUB-TYO supplier_halt escalation visible
    tyo = risk.df[(risk.df["location_id"] == "HUB-TYO") & (risk.df["scenario"] == "supplier_halt")]
    assert len(tyo) == 1
    assert bool(tyo.iloc[0]["critical_supplier_escalation"]) is True
    assert tyo.iloc[0]["operational_priority"] == "HIGH"
    assert tyo.iloc[0]["risk_category"] == "LOW"

    # Retry history & blocking DQ failure recorded in ops tables
    runs = load_pipeline_runs.__wrapped__(limit=200)
    assert runs.ok and not runs.empty
    assert runs.df["notes"].fillna("").str.contains("up_for_retry").any()

    dq_runs = load_dq_runs.__wrapped__(limit=20)
    assert dq_runs.ok and not dq_runs.empty
    assert (dq_runs.df["overall_status"] == "failed").any()

    for res in [
        load_shipments.__wrapped__("ALL"),
        load_inventory.__wrapped__("ALL"),
        load_warehouse_events.__wrapped__("ALL"),
        load_latest_weather.__wrapped__(),
        load_latest_dq_details.__wrapped__(),
        load_data_freshness.__wrapped__(),
        load_dlq_summary.__wrapped__(),
    ]:
        assert res.ok and not res.empty


def test_empty_result_and_db_disconnection_handled_gracefully(monkeypatch: pytest.MonkeyPatch) -> None:
    empty = load_disruption_risk.__wrapped__("nonexistent_scenario")
    assert empty.ok and empty.empty

    monkeypatch.setenv("POSTGRES_PORT", "54399")
    bad = run_readonly_query("SELECT 1;")
    assert not bad.ok
    assert bad.error is not None and bad.df.empty


def test_all_streamlit_pages_render_without_exceptions() -> None:
    from streamlit.testing.v1 import AppTest

    pages = [
        APP_DIR / "Home.py",
        APP_DIR / "pages" / "1_India_APAC_Risk_Map.py",
        APP_DIR / "pages" / "2_Shipment_Inventory_Intelligence.py",
        APP_DIR / "pages" / "3_Pipeline_Health_Data_Quality.py",
        APP_DIR / "pages" / "4_Risk_Explainability.py",
    ]
    for page in pages:
        at = AppTest.from_file(str(page), default_timeout=20)
        at.run()
        assert not at.exception, f"{page.name} raised exception: {at.exception}"
