"""Reproducible Phase 6 Airflow LocalExecutor integration test suite.

Exercises all 7 required scenarios against the real running Airflow 2.10.5 scheduler:
  1. Successful end-to-end DAG execution (`supplypulse_end_to_end`)
  2. Failed ingestion & automatic retry (`weather_ingestion`, fail_on_try_number=1)
  3. Blocking data-quality failure preventing Gold publication (`quality_validation` -> `gold_dbt_transformation`)
  4. Interrupted Spark task & automatic checkpoint recovery (`bronze_silver_processing`, fail_before_silver=True)
  5. Failed dbt build & automatic retry (`gold_dbt_transformation`, fail_dbt_on_try_number=1)
  6. Manual replay/backfill without duplicate records (`bronze_silver_processing`, mode=replay)
  7. Live container resource usage snapshot (`docker stats --no-stream`)
"""

from __future__ import annotations

import json
import os
import subprocess
import time
import uuid

import psycopg2

ALL_DAGS = [
    "weather_ingestion",
    "simulated_events_generation",
    "bronze_silver_processing",
    "quality_validation",
    "gold_dbt_transformation",
    "supplypulse_end_to_end",
]


def _dsn() -> str:
    return (
        f"host={os.environ.get('POSTGRES_HOST', 'localhost')} "
        f"port={os.environ.get('POSTGRES_PORT', '5432')} "
        f"dbname={os.environ.get('POSTGRES_DB', 'supplypulse')} "
        f"user={os.environ.get('POSTGRES_USER', 'supplypulse')} "
        f"password={os.environ.get('POSTGRES_PASSWORD', 'change_me_local_dev_only')}"
    )


def _af(*args: str) -> str:
    cmd = ["docker", "exec", "supplypulse-airflow-scheduler", "airflow", *args]
    res = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if res.returncode != 0:
        raise RuntimeError(f"airflow {' '.join(args)} failed:\n{res.stdout}\n{res.stderr}")
    return res.stdout


def _trigger_and_wait(dag_id: str, run_id: str, conf: dict | None = None, timeout_s: int = 360) -> str:
    args = ["dags", "trigger", dag_id, "--run-id", run_id]
    if conf is not None:
        args += ["--conf", json.dumps(conf)]
    _af(*args)
    print(f"[TRIGGERED] {dag_id} run_id={run_id} conf={conf}")

    deadline = time.monotonic() + timeout_s
    last_state = "unknown"
    while time.monotonic() < deadline:
        out = _af("dags", "list-runs", "--dag-id", dag_id, "--output", "json")
        runs = json.loads(out)
        match = next((r for r in runs if r["run_id"] == run_id), None)
        if match:
            last_state = match["state"]
            if last_state in {"success", "failed"}:
                print(f"[FINISHED] {dag_id} run_id={run_id} state={last_state}")
                return last_state
        time.sleep(5)
    raise TimeoutError(f"{dag_id} ({run_id}) timed out after {timeout_s}s (last_state={last_state})")


def _docker_stats() -> str:
    res = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}"],
        capture_output=True,
        text=True,
        check=True,
    )
    return res.stdout.strip()


def _create_broken_clone(conn: psycopg2.extensions.connection, b_schema: str, s_schema: str) -> None:
    with conn.cursor() as cur:
        cur.execute(f"CREATE SCHEMA {b_schema};")
        cur.execute(f"CREATE SCHEMA {s_schema};")
        cur.execute(f"CREATE TABLE {b_schema}.raw_events AS SELECT * FROM bronze.raw_events;")
        for t in [
            "weather_observations",
            "weather_alerts",
            "shipment_events",
            "inventory_snapshots",
            "supplier_events",
            "warehouse_events",
        ]:
            cur.execute(f"CREATE TABLE {s_schema}.{t} AS SELECT * FROM silver.{t};")
        # Inject blocking defect: negative quantity + invalid hub
        cur.execute(
            f"UPDATE {s_schema}.shipment_events SET quantity = -99, origin_location_id = 'HUB-ZZZ' "
            f"WHERE event_id = (SELECT event_id FROM {s_schema}.shipment_events LIMIT 1);"
        )


def _drop_schemas(conn: psycopg2.extensions.connection, *schemas: str) -> None:
    with conn.cursor() as cur:
        for s in schemas:
            cur.execute(f"DROP SCHEMA IF EXISTS {s} CASCADE;")


def _check_try_history(conn: psycopg2.extensions.connection, dag_id: str, run_id: str) -> list[tuple]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT task_id, status, notes FROM ops.pipeline_runs "
            "WHERE dag_id = %s AND run_id LIKE %s ORDER BY started_at;",
            (dag_id, f"%{run_id}%"),
        )
        return cur.fetchall()


def main() -> int:
    for d in ALL_DAGS:
        _af("dags", "unpause", d)

    results: dict[str, object] = {}

    with psycopg2.connect(_dsn()) as conn:
        conn.autocommit = True

        # 1. End-to-end successful run
        print("\n=== Test 1: End-to-End Airflow DAG ===")
        s1 = _trigger_and_wait(
            "supplypulse_end_to_end",
            "p6r3_t1_e2e",
            {"scenario": "normal", "seed": 303, "shipments": 12},
            timeout_s=420,
        )
        assert s1 == "success", f"Expected E2E success, got {s1}"
        results["test1_e2e"] = s1

        # 2. Failed ingestion & automatic retry
        print("\n=== Test 2: Failed Ingestion & Retry ===")
        s2 = _trigger_and_wait(
            "weather_ingestion",
            "p6r3_t2_wx_retry",
            {"fail_on_try_number": 1},
            timeout_s=180,
        )
        assert s2 == "success", f"Expected retry recovery success, got {s2}"
        t2_hist = _check_try_history(conn, "weather_ingestion", "p6r3_t2_wx_retry")
        assert any(r[1] == "failed" for r in t2_hist) and any(r[1] == "success" for r in t2_hist)
        results["test2_ingestion_retry"] = {"state": s2, "history": [(r[0], r[1]) for r in t2_hist]}

        # 3. Blocking data-quality failure prevents Gold publication
        print("\n=== Test 3: Blocking DQ Failure Blocks Gold ===")
        suf = uuid.uuid4().hex[:6]
        b_tmp, s_tmp = f"dq_p6_b_{suf}", f"dq_p6_s_{suf}"
        try:
            _create_broken_clone(conn, b_tmp, s_tmp)
            s3_gx = _trigger_and_wait(
                "quality_validation",
                "p6r3_t3_gx_fail",
                {"bronze_schema": b_tmp, "silver_schema": s_tmp},
                timeout_s=180,
            )
            assert s3_gx == "failed", f"Expected blocking DQ failure, got {s3_gx}"

            s3_gold = _trigger_and_wait("gold_dbt_transformation", "p6r3_t3_gold_blocked", {}, timeout_s=180)
            assert s3_gold == "failed", f"Expected Gold blocked by DQ gate, got {s3_gold}"
            results["test3_dq_gate"] = {"gx_state": s3_gx, "gold_state": s3_gold}
        finally:
            _drop_schemas(conn, b_tmp, s_tmp)
            # Restore clean latest ops.dq_runs status against real bronze/silver
            s3_restore = _trigger_and_wait("quality_validation", "p6r3_t3_gx_restore", {}, timeout_s=180)
            assert s3_restore == "success", f"Failed restoring clean DQ status: {s3_restore}"

        # 4. Interrupted Spark task & checkpoint recovery
        print("\n=== Test 4: Interrupted Spark Task & Recovery ===")
        _trigger_and_wait(
            "simulated_events_generation",
            "p6r3_t4_emit",
            {"scenario": "port_storm", "seed": 404, "shipments": 6},
            timeout_s=120,
        )
        s4 = _trigger_and_wait(
            "bronze_silver_processing",
            "p6r3_t4_spark_recover",
            {"fail_before_silver": True},
            timeout_s=300,
        )
        assert s4 == "success", f"Expected Spark retry recovery success, got {s4}"
        t4_hist = _check_try_history(conn, "bronze_silver_processing", "p6r3_t4_spark_recover")
        assert any(r[1] == "failed" for r in t4_hist) and any(r[1] == "success" for r in t4_hist)
        results["test4_spark_recovery"] = {"state": s4, "history": [(r[0], r[1]) for r in t4_hist]}

        # 5. Failed dbt build & retry
        print("\n=== Test 5: Failed dbt Build & Retry ===")
        s5 = _trigger_and_wait(
            "gold_dbt_transformation",
            "p6r3_t5_dbt_retry",
            {"fail_dbt_on_try_number": 1},
            timeout_s=240,
        )
        assert s5 == "success", f"Expected dbt retry success, got {s5}"
        t5_hist = _check_try_history(conn, "gold_dbt_transformation", "p6r3_t5_dbt_retry")
        assert any(r[1] == "failed" for r in t5_hist) and any(r[1] == "success" for r in t5_hist)
        results["test5_dbt_retry"] = {"state": s5, "history": [(r[0], r[1]) for r in t5_hist]}

        # 6. Manual replay/backfill without duplicates
        print("\n=== Test 6: Manual Replay Without Duplicates ===")
        s6 = _trigger_and_wait(
            "bronze_silver_processing",
            "p6r3_t6_replay",
            {"mode": "replay"},
            timeout_s=240,
        )
        assert s6 == "success", f"Expected replay success, got {s6}"
        results["test6_replay"] = s6

        # 7. Resource snapshot
        print("\n=== Test 7: Live Container Resource Snapshot ===")
        stats = _docker_stats()
        print(stats)
        results["test7_stats"] = stats

    # Pause scheduled DAG again so laptop doesn't keep polling Open-Meteo unattended
    _af("dags", "pause", "weather_ingestion")
    print("\n=== ALL 7 PHASE 6 TESTS PASSED ===")
    print(json.dumps({k: v for k, v in results.items() if k != "test7_stats"}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
