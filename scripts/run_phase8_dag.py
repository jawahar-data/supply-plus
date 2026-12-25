"""Trigger Airflow s3_archive_parquet DAG, verify success, ops.pipeline_runs, and docker stats."""

from __future__ import annotations

import json
import subprocess
import time


def af(*args: str) -> str:
    res = subprocess.run(
        ["docker", "exec", "supplypulse-airflow-scheduler", "airflow", *args],
        capture_output=True,
        text=True,
        check=True,
    )
    return res.stdout


def main() -> int:
    print("=== Airflow DAG Import Errors ===")
    print(af("dags", "list-import-errors").strip())

    af("dags", "unpause", "s3_archive_parquet")
    af("dags", "trigger", "s3_archive_parquet", "--run-id", "p8_s3_archive_01")
    t0 = time.monotonic()
    state = "running"
    while time.monotonic() - t0 < 240:
        runs = json.loads(af("dags", "list-runs", "--dag-id", "s3_archive_parquet", "--output", "json"))
        match = next((r for r in runs if r["run_id"] == "p8_s3_archive_01"), None)
        if match and match["state"] in {"success", "failed"}:
            state = match["state"]
            break
        time.sleep(3)

    elapsed_s = round(time.monotonic() - t0, 2)
    print(f"DAG_STATE={state} ELAPSED_S={elapsed_s}")
    assert state == "success", f"s3_archive_parquet ended in state={state}"

    res = subprocess.run(
        [
            "docker", "exec", "supplypulse-postgres", "psql",
            "-U", "supplypulse", "-d", "supplypulse",
            "-c",
            "SELECT run_id, dag_id, task_id, status, rows_read, rows_written, LEFT(notes, 110) "
            "FROM ops.pipeline_runs WHERE layer = 's3_archive' ORDER BY started_at DESC LIMIT 6;",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    print("\n=== ops.pipeline_runs (s3_archive) ===")
    print(res.stdout.strip())

    stats = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}"],
        capture_output=True,
        text=True,
        check=True,
    )
    print("\n=== Live Container Resource Snapshot ===")
    print(stats.stdout.strip())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
