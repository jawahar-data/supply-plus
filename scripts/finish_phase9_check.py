"""Wait for active p9_final_e2e_01, run s3_archive_parquet, audit hygiene, and pause weather_ingestion."""

from __future__ import annotations

import json
import subprocess
import time
from pathlib import Path

REPO_ROOT = Path("/home/jawahar/projects/supplypulse")


def af(*args: str) -> str:
    return subprocess.run(
        ["docker", "exec", "supplypulse-airflow-scheduler", "airflow", *args],
        capture_output=True,
        text=True,
        check=True,
    ).stdout


def wait_existing(dag_id: str, run_id: str, timeout_s: int = 360) -> str:
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout_s:
        runs = json.loads(af("dags", "list-runs", "--dag-id", dag_id, "--output", "json"))
        m = next((r for r in runs if r["run_id"] == run_id), None)
        if m and m["state"] in {"success", "failed"}:
            print(f"[DAG] {dag_id} ({run_id}) -> {m['state']} (waited {round(time.monotonic()-t0, 2)}s)")
            return m["state"]
        time.sleep(5)
    raise TimeoutError(f"{dag_id} ({run_id}) timed out")


def main() -> int:
    af("dags", "unpause", "weather_ingestion")
    af("dags", "trigger", "supplypulse_end_to_end", "--run-id", "p9_final_e2e_02", "--conf", json.dumps({"scenario": "port_storm", "seed": 999, "shipments": 12}))
    s1 = wait_existing("supplypulse_end_to_end", "p9_final_e2e_02", timeout_s=360)
    assert s1 == "success", f"p9_final_e2e_02 ended in {s1}"

    af("dags", "trigger", "s3_archive_parquet", "--run-id", "p9_final_archive_02")
    s2 = wait_existing("s3_archive_parquet", "p9_final_archive_02", timeout_s=240)
    assert s2 == "success", f"p9_final_archive_02 ended in {s2}"

    # Pause scheduled weather DAG again
    af("dags", "pause", "weather_ingestion")

    # Hygiene audit
    gi = (REPO_ROOT / ".gitignore").read_text(encoding="utf-8")
    for req in [".env", "data/bronze/*", "data/silver/*", "dbt_supplypulse/target/", ".venv/", "quality/great_expectations/gx/uncommitted/"]:
        assert req in gi, f"Missing from .gitignore: {req}"
    assert not (REPO_ROOT / ".git").exists(), ".git should not be initialized yet!"
    print("[PASS] Final E2E + MinIO archive succeeded; hygiene verified; .git NOT initialized yet.")

    # Print final DB row counts
    res = subprocess.run(
        [
            "docker", "exec", "supplypulse-postgres", "psql", "-U", "supplypulse", "-d", "supplypulse",
            "-c",
            "SELECT 'bronze.raw_events' AS tbl, COUNT(*) FROM bronze.raw_events "
            "UNION ALL SELECT 'silver.weather_observations', COUNT(*) FROM silver.weather_observations "
            "UNION ALL SELECT 'silver.shipment_events', COUNT(*) FROM silver.shipment_events "
            "UNION ALL SELECT 'silver.inventory_snapshots', COUNT(*) FROM silver.inventory_snapshots "
            "UNION ALL SELECT 'gold.fact_disruption_risk', COUNT(*) FROM gold.fact_disruption_risk "
            "UNION ALL SELECT 'ops.pipeline_runs', COUNT(*) FROM ops.pipeline_runs "
            "UNION ALL SELECT 'ops.dq_runs', COUNT(*) FROM ops.dq_runs "
            "ORDER BY 1;",
        ],
        capture_output=True, text=True, check=True,
    )
    print(res.stdout.strip())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
