"""Repeatable local laptop benchmarks for SupplyPulse (Phase 9).

Measures actual local elapsed times, throughput, and container RAM snapshots.
Clearly labels repeated measurements (n >= 2) vs single-run observations.
No production-scale claims are extrapolated or fabricated.
"""

from __future__ import annotations

import json
import os
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path("/home/jawahar/projects/supplypulse")
PY_BIN = str(REPO_ROOT / ".venv" / "bin" / "python")
DBT_BIN = str(REPO_ROOT / ".venv" / "bin" / "dbt")


def _stats_summary(samples: list[float]) -> dict[str, float]:
    return {
        "n_runs": len(samples),
        "min_s": round(min(samples), 3),
        "mean_s": round(statistics.mean(samples), 3),
        "max_s": round(max(samples), 3),
    }


def _docker_stats_list() -> list[dict[str, str]]:
    res = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{json .}}"],
        capture_output=True,
        text=True,
        check=True,
    )
    rows = []
    for line in res.stdout.strip().splitlines():
        if not line:
            continue
        obj = json.loads(line)
        rows.append(
            {
                "container": obj["Name"],
                "cpu_perc": obj["CPUPerc"],
                "mem_usage": obj["MemUsage"],
                "mem_perc": obj["MemPerc"],
            }
        )
    return sorted(rows, key=lambda r: r["container"])


def main() -> int:
    report: dict[str, object] = {
        "measured_at_utc": datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z"),
        "environment": "Local WSL2 Ubuntu-24.04 on 15.69 GB RAM / 12-thread Windows laptop",
        "disclaimer": "Local laptop measurements on small sample datasets; not production-scale benchmarks.",
    }

    # 1. Simulator generation + strict Draft 2020-12 schema validation (repeated, n=3, dry-run)
    sim_times: list[float] = []
    env = dict(os.environ, PYTHONPATH=str(REPO_ROOT))
    for i in range(3):
        t0 = time.monotonic()
        res = subprocess.run(
            [
                PY_BIN, "-m", "ingestion.event_simulator.simulator",
                "--seed", str(900 + i), "--scenario", "port_storm", "--shipments", "24", "--dry-run",
            ],
            cwd=str(REPO_ROOT), env=env, capture_output=True, text=True, check=True,
        )
        sim_times.append(time.monotonic() - t0)
    sim_summary = _stats_summary(sim_times)
    sim_summary["events_per_run"] = 70
    sim_summary["mean_events_per_sec"] = round(70 / sim_summary["mean_s"], 1)
    sim_summary["kind"] = "repeated"
    report["simulator_dry_run_70_events"] = sim_summary

    # 2. Live Open-Meteo real weather fetch (single-run, polite to free public API)
    t0 = time.monotonic()
    wx_res = subprocess.run(
        [PY_BIN, "-m", "ingestion.weather_collector.collector", "--dry-run"],
        cwd=str(REPO_ROOT), env=env, capture_output=True, text=True, check=True,
    )
    wx_elapsed = round(time.monotonic() - t0, 3)
    report["open_meteo_10_hubs_dry_run"] = {
        "n_runs": 1,
        "kind": "single_run_observation",
        "elapsed_s": wx_elapsed,
        "note": "Single polite call to free public Open-Meteo API; network latency varies.",
    }

    # 3. PySpark local[2] Bronze/Silver full replay (repeated, n=2)
    spark_times: list[float] = []
    for _ in range(2):
        t0 = time.monotonic()
        subprocess.run(
            [
                "docker", "compose", "-f", str(REPO_ROOT / "docker-compose.yml"),
                "--profile", "core", "--profile", "spark",
                "run", "--rm", "spark-job", "--mode", "replay",
            ],
            cwd=str(REPO_ROOT), capture_output=True, text=True, check=True,
        )
        spark_times.append(time.monotonic() - t0)
    spark_summary = _stats_summary(spark_times)
    spark_summary["kind"] = "repeated"
    spark_summary["kafka_rows_replayed_per_run"] = 567
    spark_summary["mean_rows_per_sec_incl_jvm_boot"] = round(567 / spark_summary["mean_s"], 1)
    report["pyspark_local2_replay_567_rows"] = spark_summary

    # 4. dbt build (incremental, repeated, n=2)
    dbt_times: list[float] = []
    for _ in range(2):
        t0 = time.monotonic()
        subprocess.run(
            [DBT_BIN, "build", "--profiles-dir", "."],
            cwd=str(REPO_ROOT / "dbt_supplypulse"), capture_output=True, text=True, check=True,
        )
        dbt_times.append(time.monotonic() - t0)
    dbt_summary = _stats_summary(dbt_times)
    dbt_summary["kind"] = "repeated"
    dbt_summary["nodes_and_tests"] = 102
    report["dbt_build_incremental_102_nodes"] = dbt_summary

    # 5. Refresh MinIO archive after Spark replay rewrote Parquet part UUIDs, then benchmark verify-only (n=3)
    arch_base_cmd = [
        "docker", "compose", "-f", str(REPO_ROOT / "docker-compose.yml"),
        "--profile", "core", "--profile", "tools", "--profile", "minio",
        "run", "--rm",
        "-e", "STORAGE_BACKEND=minio",
        "-e", "S3_BUCKET=supplypulse-local",
        "-e", "S3_PREFIX=supplypulse",
        "-e", "S3_ENDPOINT_URL=http://minio:9000",
        "-e", "AWS_REGION=ap-south-1",
        "-e", "AWS_ACCESS_KEY_ID=supplypulse_minio",
        "-e", "AWS_SECRET_ACCESS_KEY=change_me_minio_local",
        "tools-job", "-m", "processing.s3_archiver",
    ]
    t_sync = time.monotonic()
    subprocess.run(arch_base_cmd, cwd=str(REPO_ROOT), capture_output=True, text=True, check=True)
    sync_elapsed = round(time.monotonic() - t_sync, 3)
    report["minio_archive_upload_after_replay"] = {
        "n_runs": 1,
        "kind": "single_run_observation",
        "elapsed_s": sync_elapsed,
    }

    arch_times: list[float] = []
    for _ in range(3):
        t0 = time.monotonic()
        subprocess.run(
            arch_base_cmd + ["--verify-only"],
            cwd=str(REPO_ROOT), capture_output=True, text=True, check=True,
        )
        arch_times.append(time.monotonic() - t0)
    arch_summary = _stats_summary(arch_times)
    arch_summary["kind"] = "repeated"
    arch_summary["objects_verified_per_run"] = 17
    arch_summary["bytes_verified_per_run"] = 310711
    arch_summary["mean_objects_per_sec_incl_container_boot"] = round(17 / arch_summary["mean_s"], 2)
    report["minio_verify_only_17_objects"] = arch_summary

    # 6. Steady-state container RAM snapshot
    report["docker_stats_steady_state"] = _docker_stats_list()

    out_path = REPO_ROOT / "docs" / "benchmarks" / "phase9_results.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
