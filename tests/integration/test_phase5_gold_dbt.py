"""Integration tests for Phase 5 Gold layer dbt models & deterministic risk scoring."""

from __future__ import annotations

import os
import subprocess
from decimal import Decimal
from pathlib import Path

import psycopg2

DBT_DIR = Path(__file__).resolve().parents[2] / "dbt_supplypulse"
DBT_BIN = Path(__file__).resolve().parents[2] / ".venv" / "bin" / "dbt"


def _dsn() -> str:
    return (
        f"host={os.environ.get('POSTGRES_HOST', 'localhost')} "
        f"port={os.environ.get('POSTGRES_PORT', '5432')} "
        f"dbname={os.environ.get('POSTGRES_DB', 'supplypulse')} "
        f"user={os.environ.get('POSTGRES_USER', 'supplypulse')} "
        f"password={os.environ.get('POSTGRES_PASSWORD', 'change_me_local_dev_only')}"
    )


def _fetch_risk_snapshot(conn: psycopg2.extensions.connection) -> list[tuple]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT location_id, event_date, scenario,
                   weather_severity_score, shipment_delay_score,
                   inventory_shortage_score, supplier_disruption_score,
                   warehouse_congestion_score, risk_score,
                   risk_category, critical_supplier_escalation,
                   operational_priority, escalation_reason,
                   primary_driver, weather_data_status,
                   is_simulated_outcome, provenance_summary
            FROM gold.fact_disruption_risk
            ORDER BY location_id, event_date, scenario;
            """
        )
        return cur.fetchall()


def _run_dbt(*args: str) -> None:
    cmd = [str(DBT_BIN), *args, "--profiles-dir", str(DBT_DIR)]
    res = subprocess.run(cmd, cwd=str(DBT_DIR), capture_output=True, text=True, check=False)
    assert res.returncode == 0, f"dbt {' '.join(args)} failed:\n{res.stdout}\n{res.stderr}"


def test_all_four_scenarios_and_explainable_formula() -> None:
    with psycopg2.connect(_dsn()) as conn:
        rows = _fetch_risk_snapshot(conn)
        assert len(rows) > 0

        scenarios = {r[2] for r in rows}
        assert scenarios == {"normal", "port_storm", "supplier_halt", "warehouse_congestion"}

        by_hub_scen = {(r[0], r[2]): r for r in rows}

        # Every score matches weighted formula and stays strictly in [0, 100]
        for r in rows:
            w, d, inv, sup, wh, final = (float(r[3]), float(r[4]), float(r[5]), float(r[6]), float(r[7]), float(r[8]))
            for val in (w, d, inv, sup, wh, final):
                assert 0.0 <= val <= 100.0
            expected = round(0.25 * w + 0.25 * d + 0.20 * inv + 0.15 * sup + 0.15 * wh, 2)
            assert abs(final - expected) <= 0.02, f"Formula mismatch for {r[0]}/{r[2]}: {final} vs {expected}"
            assert r[15] is True  # is_simulated_outcome always true
            assert r[16] in {"real_weather+simulated_ops", "missing_weather+simulated_ops"}

        # Scenario behavioral checks (including HUB-TYO critical supplier escalation)
        tyo_halt = by_hub_scen[("HUB-TYO", "supplier_halt")]
        assert float(tyo_halt[6]) >= 90.0
        assert tyo_halt[9] == "LOW"  # Composite risk_category preserved unchanged
        assert tyo_halt[10] is True  # critical_supplier_escalation flagged
        assert tyo_halt[11] == "HIGH"  # operational_priority escalated
        assert tyo_halt[12] is not None and "Tier-1" in tyo_halt[12]
        assert by_hub_scen[("HUB-TYO", "normal")][10] is False

        assert float(by_hub_scen[("HUB-BLR", "warehouse_congestion")][7]) >= 75.0
        assert float(by_hub_scen[("HUB-MAA", "port_storm")][8]) > float(by_hub_scen[("HUB-MAA", "normal")][8])
        assert float(by_hub_scen[("HUB-TYO", "supplier_halt")][8]) > float(by_hub_scen[("HUB-TYO", "normal")][8])
        assert float(by_hub_scen[("HUB-BLR", "warehouse_congestion")][8]) > float(by_hub_scen[("HUB-BLR", "normal")][8])


def test_scoring_is_deterministic_on_rerun() -> None:
    with psycopg2.connect(_dsn()) as conn:
        before = _fetch_risk_snapshot(conn)
    _run_dbt("run", "--select", "fact_disruption_risk")
    with psycopg2.connect(_dsn()) as conn:
        after = _fetch_risk_snapshot(conn)
    assert before == after


def test_missing_weather_and_late_arriving_event_incremental() -> None:
    late_event_id = "test-late-missing-wx-001"
    late_date = "2026-12-20"
    conn = psycopg2.connect(_dsn())
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM silver.shipment_events WHERE event_id = %s;", (late_event_id,))
            cur.execute(
                """
                INSERT INTO silver.shipment_events (
                    event_id, schema_version, data_origin, simulation_seed, scenario,
                    shipment_id, route_id, origin_location_id, dest_location_id,
                    supplier_id, warehouse_id, sku_id, quantity, event_type, carrier,
                    planned_eta_ts, estimated_eta_ts, delay_minutes,
                    current_lat, current_lon, nearest_location_id, nearest_hub_name,
                    nearest_hub_distance_km, event_ts, ingested_at, event_date, batch_id
                ) VALUES (
                    %s, '1.0', 'simulated', 777, 'normal',
                    'SHP-777001', 'RT-SIN-MAA-SEA', 'HUB-SIN', 'HUB-MAA',
                    'SUP-SIN-01', 'WH-MAA-01', 'SEMI-MCU-32', 500, 'delayed', 'BayOfBengal Freight',
                    '2026-12-20T06:00:00Z', '2026-12-21T06:00:00Z', 1440,
                    12.5, 81.0, 'HUB-MAA', 'Chennai Port & Automotive Corridor',
                    102.3, '2026-12-20T08:00:00Z', NOW(), %s, 'phase5-late-test'
                );
                """,
                (late_event_id, late_date),
            )

        _run_dbt("run", "--select", "fact_shipments", "fact_disruption_risk")

        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) FROM gold.fact_shipments WHERE event_id = %s;",
                (late_event_id,),
            )
            assert cur.fetchone()[0] == 1

            cur.execute(
                """
                SELECT weather_severity_score, weather_data_status,
                       contributing_factors, provenance_summary, shipment_delay_score
                FROM gold.fact_disruption_risk
                WHERE location_id = 'HUB-MAA' AND event_date = %s AND scenario = 'normal';
                """,
                (late_date,),
            )
            row = cur.fetchone()
            assert row is not None
            wx_score, wx_status, factors, prov, delay_score = row
            assert wx_score == Decimal("0.00")
            assert wx_status == "missing"
            assert "weather=missing" in factors
            assert prov == "missing_weather+simulated_ops"
            assert float(delay_score) == 100.0
    finally:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM silver.shipment_events WHERE event_id = %s;", (late_event_id,))
        conn.close()
        # Restore Gold incremental tables cleanly without the synthetic test event
        _run_dbt("run", "--full-refresh", "--select", "fact_shipments", "fact_disruption_risk")
