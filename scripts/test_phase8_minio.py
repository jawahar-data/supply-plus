"""Live Phase 8 MinIO integration test suite (run inside tools-job container).

Verifies:
  1. Upload & retrieve Parquet files to/from MinIO
  2. SHA-256 & row-count archive integrity
  3. Partition structure (ingest_date, failed_date, event_date, event_type)
  4. Idempotent rerun (0 re-uploads)
  5. Interrupted upload retry recovery (using isolated test prefix)
  6. Invalid credentials & unavailable storage failure handling
"""

from __future__ import annotations

import json
import os
import sys
import uuid

from botocore.exceptions import ClientError, EndpointConnectionError

from processing.s3_archiver import run_archive
from processing.storage import StorageConfig


def main() -> int:
    bucket = os.environ.get("S3_BUCKET", "supplypulse-local")
    endpoint = os.environ.get("S3_ENDPOINT_URL", "http://minio:9000")
    base_prefix = os.environ.get("S3_PREFIX", "supplypulse")

    # 1. Full archive upload + integrity verification
    cfg = StorageConfig(
        backend="minio",
        s3_bucket=bucket,
        s3_prefix=base_prefix,
        s3_endpoint_url=endpoint,
    )
    m1 = run_archive(cfg, verify_only=False)
    assert m1["total_objects"] > 0
    assert all(o["verified"] for o in m1["objects"])
    print(
        f"[PASS] Uploaded & verified {m1['total_objects']} Parquet objects "
        f"(rows={m1['total_rows']}, bytes={m1['total_bytes']}, elapsed_s={m1['elapsed_s']})"
    )

    # 2. Verify Hive partition structure
    keys = [o["key"] for o in m1["objects"]]
    assert any("/bronze/raw_events/ingest_date=" in k for k in keys), f"Missing ingest_date partition: {keys}"
    assert any("/bronze/dlq_events/failed_date=" in k for k in keys), f"Missing failed_date partition: {keys}"
    assert any("/silver/weather_observations/event_date=" in k for k in keys), f"Missing weather event_date: {keys}"
    assert any("/silver/shipment_events/event_date=" in k and "/event_type=" in k for k in keys), (
        f"Missing shipment event_date/event_type partition: {keys}"
    )
    assert any("/silver/supplier_events/event_date=" in k and "/event_type=" in k for k in keys)
    assert any("/silver/warehouse_events/event_date=" in k and "/event_type=" in k for k in keys)
    print("[PASS] Verified Hive partitions: ingest_date, failed_date, event_date, and event_type")

    # 3. Idempotent rerun (all objects skipped via matching SHA-256 metadata)
    m2 = run_archive(cfg, verify_only=False)
    assert m2["uploaded"] == 0 and m2["skipped_idempotent"] == m2["total_objects"]
    print(f"[PASS] Idempotent rerun skipped {m2['skipped_idempotent']}/{m2['total_objects']} unchanged objects")

    # 4. Interrupted upload + automatic retry recovery on isolated prefix
    retry_prefix = f"{base_prefix}_retry_{uuid.uuid4().hex[:6]}"
    retry_cfg = StorageConfig(
        backend="minio",
        s3_bucket=bucket,
        s3_prefix=retry_prefix,
        s3_endpoint_url=endpoint,
    )
    m3 = run_archive(retry_cfg, verify_only=False, simulate_interrupt_suffix=".parquet", max_retries=3)
    assert m3["retries_used"] >= 1 and m3["uploaded"] == m3["total_objects"]
    print(f"[PASS] Interrupted upload recovered cleanly (retries_used={m3['retries_used']}, verified={m3['total_objects']})")

    # 5. Invalid credentials failure
    orig_secret = os.environ.get("AWS_SECRET_ACCESS_KEY", "")
    os.environ["AWS_SECRET_ACCESS_KEY"] = "definitely_wrong_secret_key"
    try:
        try:
            run_archive(cfg, verify_only=True, max_retries=1)
            raise AssertionError("Expected invalid-credentials error!")
        except ClientError as exc:
            print(f"[PASS] Invalid credentials cleanly rejected ({exc.response['Error']['Code']})")
    finally:
        os.environ["AWS_SECRET_ACCESS_KEY"] = orig_secret

    # 6. Unavailable storage endpoint failure
    bad_cfg = StorageConfig(
        backend="minio",
        s3_bucket=bucket,
        s3_prefix=base_prefix,
        s3_endpoint_url="http://127.0.0.1:19999",
    )
    try:
        run_archive(bad_cfg, verify_only=True, max_retries=1)
        raise AssertionError("Expected unavailable-endpoint error!")
    except EndpointConnectionError:
        print("[PASS] Unavailable storage endpoint cleanly failed without crashing local pipelines")

    print("\n" + json.dumps({k: v for k, v in m1.items() if k != "objects"}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
