"""Archive Bronze & Silver Parquet datasets to MinIO or AWS S3 with integrity verification.

Partition layout in object storage:
  Bronze:
    <prefix>/bronze/raw_events/ingest_date=YYYY-MM-DD/part-*.parquet
    <prefix>/bronze/dlq_events/failed_date=YYYY-MM-DD/part-*.parquet
  Silver:
    <prefix>/silver/weather_observations/event_date=YYYY-MM-DD/part-*.parquet
    <prefix>/silver/inventory_snapshots/event_date=YYYY-MM-DD/part-*.parquet
    <prefix>/silver/<event_table>/event_date=YYYY-MM-DD/event_type=<type>/data.parquet
      (for shipment_events, supplier_events, warehouse_events, weather_alerts)

Features:
  - Reuses processing.storage.StorageConfig (STORAGE_BACKEND=minio | s3)
  - Computes SHA-256 checksum, byte size, and Parquet row count for every file
  - Idempotent upload: skips remote objects whose stored SHA-256 metadata matches
  - Retry with exponential backoff on transient upload/verify failures
  - Writes manifest JSON to <prefix>/_manifests/archive_<run_id>.json
  - Verifies remote integrity via HEAD + full download SHA-256 check
  - Logs execution metrics to ops.pipeline_runs when POSTGRES_HOST is configured
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import random
import tempfile
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from processing.storage import StorageConfig

BRONZE_DATASETS: dict[str, str] = {
    "raw_events": "ingest_date",
    "dlq_events": "failed_date",
}

SILVER_DATASETS: dict[str, tuple[str, str | None]] = {
    "weather_observations": ("event_date", None),
    "weather_alerts": ("event_date", "event_type"),
    "shipment_events": ("event_date", "event_type"),
    "inventory_snapshots": ("event_date", None),
    "supplier_events": ("event_date", "event_type"),
    "warehouse_events": ("event_date", "event_type"),
}


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _utc_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def collect_archive_items(data_root: Path) -> list[dict[str, Any]]:
    """Build deterministic list of Parquet blobs partitioned by date (and event_type where applicable)."""
    items: list[dict[str, Any]] = []

    # 1. Bronze: preserve raw Parquet files verbatim under ingest_date / failed_date partitions
    for dataset, date_col in BRONZE_DATASETS.items():
        base = data_root / "bronze" / dataset
        if not base.exists():
            continue
        for pfile in sorted(base.rglob("*.parquet")):
            rel = pfile.relative_to(base).as_posix()
            raw = pfile.read_bytes()
            tbl = pq.read_table(io.BytesIO(raw))
            items.append(
                {
                    "layer": "bronze",
                    "dataset": dataset,
                    "rel_key": f"bronze/{dataset}/{rel}",
                    "partition_cols": [date_col],
                    "rows": int(tbl.num_rows),
                    "size_bytes": len(raw),
                    "sha256": sha256_bytes(raw),
                    "data": raw,
                }
            )

    # 2. Silver: partition by event_date (and event_type when applicable)
    for dataset, (date_col, type_col) in SILVER_DATASETS.items():
        base = data_root / "silver" / dataset
        if not base.exists() or not any(base.rglob("*.parquet")):
            continue

        if type_col is None:
            for pfile in sorted(base.rglob("*.parquet")):
                rel = pfile.relative_to(base).as_posix()
                raw = pfile.read_bytes()
                tbl = pq.read_table(io.BytesIO(raw))
                items.append(
                    {
                        "layer": "silver",
                        "dataset": dataset,
                        "rel_key": f"silver/{dataset}/{rel}",
                        "partition_cols": [date_col],
                        "rows": int(tbl.num_rows),
                        "size_bytes": len(raw),
                        "sha256": sha256_bytes(raw),
                        "data": raw,
                    }
                )
        else:
            # Read dataset and emit deterministic Hive partitions: event_date=.../event_type=.../data.parquet
            full_table = pq.read_table(base)
            if full_table.num_rows == 0:
                continue
            df = full_table.to_pandas()
            for (ev_date, ev_type), grp in df.groupby([date_col, type_col], sort=True, observed=True):
                part_tbl = pa.Table.from_pandas(grp.drop(columns=[date_col, type_col]), preserve_index=False)
                buf = io.BytesIO()
                pq.write_table(part_tbl, buf, compression="snappy")
                raw = buf.getvalue()
                rel_key = f"silver/{dataset}/{date_col}={ev_date}/{type_col}={ev_type}/data.parquet"
                items.append(
                    {
                        "layer": "silver",
                        "dataset": dataset,
                        "rel_key": rel_key,
                        "partition_cols": [date_col, type_col],
                        "rows": int(part_tbl.num_rows),
                        "size_bytes": len(raw),
                        "sha256": sha256_bytes(raw),
                        "data": raw,
                    }
                )

    return items


def _head_matches(client: Any, bucket: str, key: str, expected_sha: str, expected_size: int) -> bool:
    from botocore.exceptions import ClientError

    try:
        resp = client.head_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code in {"404", "NoSuchKey", "NotFound"}:
            return False
        raise
    meta = resp.get("Metadata", {}) or {}
    return meta.get("sha256") == expected_sha and int(resp.get("ContentLength", -1)) == expected_size


def _upload_with_retry(
    client: Any,
    bucket: str,
    key: str,
    data: bytes,
    metadata: dict[str, str],
    *,
    max_retries: int = 3,
    base_backoff_s: float = 0.5,
    fail_once_key: str | None = None,
) -> int:
    """Upload object bytes with retry; fail_once_key simulates an interrupted upload on attempt 1."""
    last_exc: Exception | None = None
    for attempt in range(1, max_retries + 1):
        try:
            if fail_once_key and key.endswith(fail_once_key) and attempt == 1:
                raise ConnectionError(f"Simulated interrupted upload on attempt 1 for {key}")
            client.put_object(
                Bucket=bucket,
                Key=key,
                Body=data,
                ContentType="application/octet-stream",
                Metadata=metadata,
            )
            return attempt
        except Exception as exc:
            last_exc = exc
            if attempt < max_retries:
                time.sleep(base_backoff_s * (2 ** (attempt - 1)) + random.uniform(0.0, 0.2))
    assert last_exc is not None
    raise last_exc


def _log_pipeline_run(
    *,
    run_id: str,
    status: str,
    started_at: str,
    files_uploaded: int,
    files_verified: int,
    notes: str,
) -> None:
    if not os.environ.get("POSTGRES_HOST"):
        return
    try:
        import psycopg2

        dsn = (
            f"host={os.environ['POSTGRES_HOST']} "
            f"port={os.environ.get('POSTGRES_PORT', '5432')} "
            f"dbname={os.environ.get('POSTGRES_DB', 'supplypulse')} "
            f"user={os.environ.get('POSTGRES_USER', 'supplypulse')} "
            f"password={os.environ.get('POSTGRES_PASSWORD', 'change_me_local_dev_only')}"
        )
        with psycopg2.connect(dsn) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO ops.pipeline_runs (
                        run_id, dag_id, task_id, layer, started_at, ended_at,
                        status, rows_read, rows_written, rows_dlq, dq_passed, notes
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 0, %s, %s)
                    ON CONFLICT (run_id) DO UPDATE SET
                        ended_at = EXCLUDED.ended_at,
                        status = EXCLUDED.status,
                        rows_read = EXCLUDED.rows_read,
                        rows_written = EXCLUDED.rows_written,
                        dq_passed = EXCLUDED.dq_passed,
                        notes = EXCLUDED.notes
                    """,
                    (
                        run_id,
                        "s3_archive",
                        "archive_bronze_silver_to_s3",
                        "s3_archive",
                        started_at,
                        _utc_iso(),
                        status,
                        files_verified,
                        files_uploaded,
                        status == "success",
                        notes[:400],
                    ),
                )
            conn.commit()
    except Exception:
        pass  # Do not mask primary archive error with logging failure


def run_archive(
    storage: StorageConfig | None = None,
    *,
    verify_only: bool = False,
    max_retries: int = 3,
    simulate_interrupt_suffix: str | None = None,
) -> dict[str, Any]:
    cfg = storage or StorageConfig.from_env()
    if cfg.backend == "local":
        raise ValueError("Archive requires STORAGE_BACKEND='minio' or 's3'.")

    run_id = f"arch-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"
    started_at = _utc_iso()
    t0 = time.monotonic()

    items = collect_archive_items(cfg.local_root)
    client = cfg.create_s3_client(timeout_s=10, max_attempts=max_retries)

    uploaded = 0
    skipped_idempotent = 0
    retries_used = 0
    manifest_entries: list[dict[str, Any]] = []

    try:
        for item in items:
            key = cfg.object_key(item["rel_key"])
            if not verify_only:
                if _head_matches(client, cfg.s3_bucket, key, item["sha256"], item["size_bytes"]):
                    skipped_idempotent += 1
                else:
                    attempts = _upload_with_retry(
                        client,
                        cfg.s3_bucket,
                        key,
                        item["data"],
                        metadata={
                            "sha256": item["sha256"],
                            "layer": item["layer"],
                            "dataset": item["dataset"],
                            "rows": str(item["rows"]),
                            "archived_at": started_at,
                        },
                        max_retries=max_retries,
                        fail_once_key=simulate_interrupt_suffix if uploaded == 0 else None,
                    )
                    uploaded += 1
                    retries_used += attempts - 1

            # Verify integrity by downloading bytes back, checking SHA-256 & Parquet readability
            resp = client.get_object(Bucket=cfg.s3_bucket, Key=key)
            remote_bytes = resp["Body"].read()
            remote_sha = sha256_bytes(remote_bytes)
            if remote_sha != item["sha256"]:
                raise RuntimeError(
                    f"Integrity mismatch for s3://{cfg.s3_bucket}/{key}: "
                    f"local={item['sha256']} remote={remote_sha}"
                )
            with tempfile.NamedTemporaryFile(suffix=".parquet") as tf:
                tf.write(remote_bytes)
                tf.flush()
                remote_rows = int(pq.read_table(tf.name).num_rows)
            if remote_rows != item["rows"]:
                raise RuntimeError(
                    f"Row count mismatch for s3://{cfg.s3_bucket}/{key}: "
                    f"local={item['rows']} remote={remote_rows}"
                )

            manifest_entries.append(
                {
                    "layer": item["layer"],
                    "dataset": item["dataset"],
                    "key": key,
                    "partition_cols": item["partition_cols"],
                    "rows": item["rows"],
                    "size_bytes": item["size_bytes"],
                    "sha256": item["sha256"],
                    "verified": True,
                }
            )

        elapsed_s = round(time.monotonic() - t0, 2)
        manifest = {
            "run_id": run_id,
            "backend": cfg.backend,
            "bucket": cfg.s3_bucket,
            "prefix": cfg.s3_prefix,
            "created_at": _utc_iso(),
            "elapsed_s": elapsed_s,
            "verify_only": verify_only,
            "total_objects": len(manifest_entries),
            "uploaded": uploaded,
            "skipped_idempotent": skipped_idempotent,
            "retries_used": retries_used,
            "total_bytes": sum(e["size_bytes"] for e in manifest_entries),
            "total_rows": sum(e["rows"] for e in manifest_entries),
            "objects": manifest_entries,
        }

        if not verify_only:
            manifest_key = cfg.object_key("_manifests", f"archive_{run_id}.json")
            manifest_bytes = json.dumps(manifest, indent=2).encode("utf-8")
            client.put_object(
                Bucket=cfg.s3_bucket,
                Key=manifest_key,
                Body=manifest_bytes,
                ContentType="application/json",
            )
            manifest["manifest_key"] = manifest_key

        notes = (
            f"backend={cfg.backend} bucket={cfg.s3_bucket} total={manifest['total_objects']} "
            f"uploaded={uploaded} skipped={skipped_idempotent} retries={retries_used} "
            f"bytes={manifest['total_bytes']} elapsed_s={elapsed_s}"
        )
        _log_pipeline_run(
            run_id=run_id,
            status="success",
            started_at=started_at,
            files_uploaded=uploaded,
            files_verified=len(manifest_entries),
            notes=notes,
        )
        return manifest
    except Exception as exc:
        elapsed_s = round(time.monotonic() - t0, 2)
        _log_pipeline_run(
            run_id=run_id,
            status="failed",
            started_at=started_at,
            files_uploaded=uploaded,
            files_verified=len(manifest_entries),
            notes=f"backend={cfg.backend} elapsed_s={elapsed_s} error={type(exc).__name__}: {str(exc)[:250]}",
        )
        raise


def main() -> int:
    parser = argparse.ArgumentParser(description="Archive Bronze & Silver Parquet to MinIO/AWS S3")
    parser.add_argument("--verify-only", action="store_true")
    parser.add_argument("--max-retries", type=int, default=3)
    parser.add_argument("--simulate-interrupt-suffix", default=None)
    args = parser.parse_args()

    manifest = run_archive(
        verify_only=args.verify_only,
        max_retries=args.max_retries,
        simulate_interrupt_suffix=args.simulate_interrupt_suffix,
    )
    print(
        json.dumps(
            {k: v for k, v in manifest.items() if k != "objects"},
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
