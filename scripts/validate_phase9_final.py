"""Final Phase 9 E2E validation: supplypulse_end_to_end -> s3_archive_parquet -> hygiene check."""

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


def wait_dag(dag_id: str, run_id: str, conf: dict | None = None, timeout_s: int = 420) -> str:
    args = ["dags", "trigger", dag_id, "--run-id", run_id]
    if conf:
        args += ["--conf", json.dumps(conf)]
    af(*args)
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout_s:
        runs = json.loads(af("dags", "list-runs", "--dag-id", dag_id, "--output", "json"))
        m = next((r for r in runs if r["run_id"] == run_id), None)
        if m and m["state"] in {"success", "failed"}:
            print(f"[DAG] {dag_id} ({run_id}) -> {m['state']} in {round(time.monotonic()-t0, 2)}s")
            return m["state"]
        time.sleep(5)
    raise TimeoutError(f"{dag_id} timed out")


def main() -> int:
    # Ensure child DAGs are unpaused before triggering end-to-end orchestrator
    af("dags", "unpause", "weather_ingestion")
    # 1. Full E2E run (weather + simulated -> Spark -> GX -> dbt Gold)
    s1 = wait_dag(
        "supplypulse_end_to_end",
        "p9_final_e2e_02",
        {"scenario": "port_storm", "seed": 999, "shipments": 12},
        timeout_s=420,
    )
    assert s1 == "success", f"E2E failed: {s1}"

    # 2. Full archival run to MinIO + SHA-256 verification
    s2 = wait_dag("s3_archive_parquet", "p9_final_archive_01", timeout_s=240)
    assert s2 == "success", f"S3 archive failed: {s2}"

    # 3. Clean-clone hygiene summary
    gitignore = (REPO_ROOT / ".gitignore").read_text(encoding="utf-8")
    required_ignores = [".env", "data/bronze/*", "data/silver/*", "dbt_supplypulse/target/", ".venv/", "quality/great_expectations/gx/uncommitted/"]
    missing = [pat for pat in required_ignores if pat not in gitignore]
    assert not missing, f"Missing .gitignore entries: {missing}"
    print("[PASS] .gitignore excludes .env, local data, dbt target, .venv, and GX uncommitted docs.")

    # Confirm .git is NOT initialized yet (awaiting user review)
    print(f"[INFO] .git exists: {(REPO_ROOT / '.git').exists()}")

    # Keep weather_ingestion paused so laptop isn't polled unattended
    af("dags", "pause", "weather_ingestion")
    print("[PASS] Final Phase 9 E2E validation complete.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
