# Phase 8 Runbook — AWS S3 Storage Integration (Verified Locally via MinIO)

## 1. Architecture & Cost Safety
- **Zero paid AWS resources used.** All live tests ran against local S3-compatible **MinIO** (`cgr.dev/chainguard/minio:latest` — switched after MinIO removed community `minio/minio` & `minio/mc` images from Docker Hub).
- **Bucket bootstrap:** `minio-init` uses our existing `supplypulse/tools-job:3.12` (`boto3`) image to wait for `/minio/health/live` and idempotently create private bucket **`supplypulse-local`** (no extra image pull).
- **Storage adapter (`processing/storage.py`):** Reuses `STORAGE_BACKEND=local | minio | s3`. Switching to real AWS S3 requires env-var changes only — zero code changes.
- **Archiver (`processing/s3_archiver.py`):**
  - Bronze partitions: `bronze/raw_events/ingest_date=YYYY-MM-DD/part-*.parquet`, `bronze/dlq_events/failed_date=YYYY-MM-DD/part-*.parquet`.
  - Silver partitions: `silver/{weather_observations,inventory_snapshots}/event_date=YYYY-MM-DD/part-*.parquet` and `silver/{weather_alerts,shipment_events,supplier_events,warehouse_events}/event_date=YYYY-MM-DD/event_type=<type>/data.parquet`.
  - Computes SHA-256 checksum, byte size, and Parquet row count per object; skips unchanged objects idempotently via metadata; retries interrupted uploads with exponential backoff; writes `_manifests/archive_<run_id>.json`; logs outcomes to `ops.pipeline_runs`.
- **Airflow DAG (`dags/dag_s3_archive.py`):** `s3_archive_parquet` (`archive_bronze_silver_to_s3 >> verify_s3_archive_integrity`, retries=2, env-var-only creds).
- **AWS Templates (`infra/aws/`):** `iam-least-privilege-policy.json` (prefix-scoped, no `s3:*`, no `DeleteObject`/`DeleteBucket`), `s3-lifecycle-policy.json` (Bronze Standard→IA→Glacier IR→Deep Archive; Silver Standard→IA→Glacier; abort incomplete multipart after 7d), and `infra/aws/README.md`.

## 2. Real Issues Caught & Fixed During Live Testing
1. **Docker Hub MinIO image removal:** Switched from `minio/minio` + `minio/mc` to maintained **`cgr.dev/chainguard/minio:latest`** + `boto3` init script.
2. **Stale `boto3` default session credential caching:** Updating `os.environ["AWS_SECRET_ACCESS_KEY"]` inside the same Python process didn't refresh `boto3.DEFAULT_SESSION`. Updated `StorageConfig.create_s3_client()` to instantiate a fresh `boto3.Session().client(...)` so rotated/changed credentials are always honored immediately.
3. **Pandas `FutureWarning` silenced:** Added `observed=True` to `df.groupby(..., observed=True)` in `s3_archiver.py`.

## 3. Actual Phase 8 Verification Results (`2026-12-24`)
- **Offline unit tests (`pytest tests/unit/`):** **`15 passed in 0.51s`** (Phases 2, 3, and 8).
- **Live MinIO integration suite (`scripts/test_phase8_minio.py`):**
  - `[PASS]` Uploaded & verified **`17` Parquet objects** (**`1,104` rows**, **`310,711` bytes**, `elapsed_s=1.28s` on verify rerun / `2.49s` initial upload).
  - `[PASS]` Verified Hive partitions: `ingest_date`, `failed_date`, `event_date`, and `event_type`.
  - `[PASS]` Idempotent rerun skipped **`17/17`** unchanged objects (`0` re-uploads).
  - `[PASS]` Interrupted upload recovered cleanly (`retries_used=1`, `verified=17`).
  - `[PASS]` Invalid credentials cleanly rejected (`ClientError: SignatureDoesNotMatch`).
  - `[PASS]` Unavailable endpoint (`http://127.0.0.1:19999`) cleanly failed (`EndpointConnectionError`) without affecting local pipelines.
- **Airflow DAG (`s3_archive_parquet`, run `p8_s3_archive_01`):**
  - `airflow dags list-import-errors`: **`No data found`** (all 7 DAGs valid).
  - **`DAG_STATE=success`, `ELAPSED_S=13.23s`** — both `archive_bronze_silver_to_s3` (`1.18s`, `skipped=17`) and `verify_s3_archive_integrity` (`1.21s`, `17/17` verified) logged cleanly to `ops.pipeline_runs`.
- **Phase 3 Bronze/Silver regression (`scripts/verify_phase3_consistency.py`):** **`[PASS]`** — exact **1,104 rows** reconciled 1:1 with the MinIO archive (`bronze=567`, `weather=40`, `shipments=126`, `inventory=288`, `suppliers=48`, `warehouses=32`, `dlq=3`; **`0` duplicates**, `126/126` geo-enriched).

### Live `docker stats --no-stream` (All 6 Always-On Services Together)
| Container | CPU % | Memory Usage / Limit | Mem % |
| --- | ---: | --- | ---: |
| `supplypulse-airflow-webserver` | `0.27%` | `741.7 MiB / 1 GiB` | `72.43%` |
| `supplypulse-airflow-scheduler` | `5.16%` | `366.9 MiB / 1.25 GiB` | `28.66%` |
| `supplypulse-kafka` | `1.96%` | `377.4 MiB / 1.25 GiB` | `29.49%` |
| `supplypulse-streamlit` | `0.59%` | `94.13 MiB / 512 MiB` | `18.39%` |
| `supplypulse-minio` | `0.00%` | `75.84 MiB / 512 MiB` | `14.81%` |
| `supplypulse-postgres` | `1.33%` | `52.53 MiB / 768 MiB` | `6.84%` |

*(Combined steady-state across all 6 running services: **`~1.67 GiB`** on a 16 GB laptop!)*

## 4. Useful Commands (Inside `~/projects/supplypulse`)
```bash
# Start MinIO + bucket init alongside core services
docker compose --profile core --profile minio up -d

# MinIO Console (loopback only): http://localhost:9001
# Run live archival test suite
docker compose --profile core --profile tools --profile minio run --rm \
  -e STORAGE_BACKEND=minio -e S3_BUCKET=supplypulse-local -e S3_PREFIX=supplypulse \
  -e S3_ENDPOINT_URL=http://minio:9000 -e AWS_REGION=ap-south-1 \
  -e AWS_ACCESS_KEY_ID="$MINIO_ROOT_USER" -e AWS_SECRET_ACCESS_KEY="$MINIO_ROOT_PASSWORD" \
  -v "$PWD/scripts:/opt/supplypulse/scripts:ro" \
  tools-job /opt/supplypulse/scripts/test_phase8_minio.py

# Trigger Airflow archival DAG
docker exec supplypulse-airflow-scheduler airflow dags trigger s3_archive_parquet
```
