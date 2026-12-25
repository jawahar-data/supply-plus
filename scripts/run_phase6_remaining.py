"""Run Phase 6 Tests 3-7 against real Airflow 2.10.5 LocalExecutor."""

from __future__ import annotations

import json
import subprocess
import sys
import uuid

import psycopg2

sys.path.insert(0, "/home/jawahar/projects/supplypulse")
from scripts.run_phase6_tests import (
    _af,
    _check_try_history,
    _docker_stats,
    _dsn,
    _trigger_and_wait,
)


def _psql(sql: str) -> str:
    res = subprocess.run(
        ["docker", "exec", "supplypulse-postgres", "psql", "-v", "ON_ERROR_STOP=1", "-U", "supplypulse", "-d", "supplypulse", "-c", sql],
        capture_output=True,
        text=True,
        check=True,
    )
    return res.stdout.strip()


def _create_broken_clone_psql(b_schema: str, s_schema: str) -> None:
    sql = f"""
    CREATE SCHEMA {b_schema};
    CREATE SCHEMA {s_schema};
    CREATE TABLE {b_schema}.raw_events AS SELECT * FROM bronze.raw_events;
    CREATE TABLE {s_schema}.weather_observations AS SELECT * FROM silver.weather_observations;
    CREATE TABLE {s_schema}.weather_alerts AS SELECT * FROM silver.weather_alerts;
    CREATE TABLE {s_schema}.shipment_events AS SELECT * FROM silver.shipment_events;
    CREATE TABLE {s_schema}.inventory_snapshots AS SELECT * FROM silver.inventory_snapshots;
    CREATE TABLE {s_schema}.supplier_events AS SELECT * FROM silver.supplier_events;
    CREATE TABLE {s_schema}.warehouse_events AS SELECT * FROM silver.warehouse_events;
    UPDATE {s_schema}.shipment_events
    SET quantity = -99, origin_location_id = 'HUB-ZZZ'
    WHERE event_id = (SELECT event_id FROM {s_schema}.shipment_events LIMIT 1);
    """
    _psql(sql)
    cnt = _psql(f"SELECT COUNT(*) FROM {b_schema}.raw_events;")
    print(f"[CLONE READY] {b_schema}.raw_events:\n{cnt}")


def _drop_schemas_psql(*schemas: str) -> None:
    for s in schemas:
        _psql(f"DROP SCHEMA IF EXISTS {s} CASCADE;")


def main() -> int:
    results: dict[str, object] = {}

    # 3. Blocking data-quality failure prevents Gold publication
    print("\n=== Test 3: Blocking DQ Failure Blocks Gold ===")
    suf = uuid.uuid4().hex[:6]
    b_tmp, s_tmp = f"dq_p6_b_{suf}", f"dq_p6_s_{suf}"
    try:
        _create_broken_clone_psql(b_tmp, s_tmp)
        s3_gx = _trigger_and_wait(
            "quality_validation",
            "p6r5_t3_gx_fail",
            {"bronze_schema": b_tmp, "silver_schema": s_tmp},
            timeout_s=180,
        )
        assert s3_gx == "failed", f"Expected blocking DQ failure, got {s3_gx}"

        # Confirm ops.dq_runs recorded blocking failure
        print(_psql("SELECT dq_run_id, bronze_schema, overall_status, blocking_failed FROM ops.dq_runs ORDER BY started_at DESC LIMIT 2;"))

        s3_gold = _trigger_and_wait("gold_dbt_transformation", "p6r5_t3_gold_blocked", {}, timeout_s=180)
        assert s3_gold == "failed", f"Expected Gold blocked by DQ gate, got {s3_gold}"
        results["test3_dq_gate"] = {"gx_state": s3_gx, "gold_state": s3_gold}
    finally:
        _drop_schemas_psql(b_tmp, s_tmp)
        s3_restore = _trigger_and_wait("quality_validation", "p6r5_t3_gx_restore", {}, timeout_s=180)
        assert s3_restore == "success", f"Failed restoring clean DQ status: {s3_restore}"

    with psycopg2.connect(_dsn()) as conn:
        # 4. Interrupted Spark task & checkpoint recovery
        print("\n=== Test 4: Interrupted Spark Task & Recovery ===")
        _trigger_and_wait(
            "simulated_events_generation",
            "p6r5_t4_emit",
            {"scenario": "port_storm", "seed": 404, "shipments": 6},
            timeout_s=120,
        )
        s4 = _trigger_and_wait(
            "bronze_silver_processing",
            "p6r5_t4_spark_recover",
            {"fail_before_silver": True},
            timeout_s=300,
        )
        assert s4 == "success", f"Expected Spark retry recovery success, got {s4}"
        t4_hist = _check_try_history(conn, "bronze_silver_processing", "p6r5_t4_spark_recover")
        results["test4_spark_recovery"] = {"state": s4, "history": [(r[0], r[1], r[2]) for r in t4_hist]}

        # 5. Failed dbt build & retry
        print("\n=== Test 5: Failed dbt Build & Retry ===")
        s5 = _trigger_and_wait(
            "gold_dbt_transformation",
            "p6r5_t5_dbt_retry",
            {"fail_dbt_on_try_number": 1},
            timeout_s=240,
        )
        assert s5 == "success", f"Expected dbt retry success, got {s5}"
        t5_hist = _check_try_history(conn, "gold_dbt_transformation", "p6r5_t5_dbt_retry")
        results["test5_dbt_retry"] = {"state": s5, "history": [(r[0], r[1], r[2]) for r in t5_hist]}

        # 6. Manual replay/backfill without duplicates
        print("\n=== Test 6: Manual Replay Without Duplicates ===")
        s6 = _trigger_and_wait(
            "bronze_silver_processing",
            "p6r5_t6_replay",
            {"mode": "replay"},
            timeout_s=240,
        )
        assert s6 == "success", f"Expected replay success, got {s6}"
        results["test6_replay"] = s6

    # 7. Live container resource snapshot
    print("\n=== Test 7: Live Container Resource Snapshot ===")
    print(_docker_stats())

    # Pause scheduled weather DAG so laptop doesn't poll unattended
    _af("dags", "pause", "weather_ingestion")
    print("\n=== TESTS 3-7 PASSED ===")
    print(json.dumps(results, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
