# Security, Reproducibility & Operations Guide

## 1. Verified Version Matrix
| Component | Verified Version / Image | Notes |
| --- | --- | --- |
| **Host OS / WSL2** | Windows 11 + `Ubuntu-24.04` (WSL2) | `15.69 GB` RAM, 12 logical CPUs |
| **Python (local `.venv` & containers)** | `3.12.3` (WSL2) / `python:3.12-slim-bookworm` | Windows host has `3.14.3`/`3.13` (not used for Airflow) |
| **Java (inside `spark-job` container)** | OpenJDK `17` (`openjdk-17-jre-headless`) | No host Java install required |
| **Apache Kafka** | `apache/kafka:3.9.2` (KRaft mode, no ZooKeeper) | Single broker, `RF=1`, `-Xmx512m` |
| **PySpark** | `3.5.5` + `spark-sql-kafka-0-10_2.12:3.5.5` | `local[2]`, `1g` driver, pre-cached JARs |
| **PostgreSQL** | `postgres:16-alpine` | Shared instance with logical schemas |
| **Great Expectations** | `1.25.0` | Runs in `tools-job` / `.venv` (0 MB idle) |
| **dbt** | `dbt-core==1.12.8` + `dbt-postgres==1.11.0` | Stable (replaced `1.13.0-b1` beta) |
| **Apache Airflow** | `apache/airflow:2.10.5-python3.12` | `LocalExecutor`, `airflow_meta` schema |
| **Streamlit** | `1.69.0` (`plotly 5.24.1`, `pydeck 0.9.4`) | Read-only `supplypulse_reader` role |
| **MinIO (local S3 emulator)** | `cgr.dev/chainguard/minio@sha256:c9932482...` | Pinned immutable digest (zero AWS spend) |

## 2. Security Audit Summary (`2026-12-24`)
- **Secret scan:** `0` AWS keys (`AKIA*`), `0` private keys, `0` GitHub tokens (`ghp_*`) found across repo source files.
- **`.env` handling:** `.env` exists locally only in `~/projects/supplypulse/.env` and is excluded by `.gitignore`. Only `.env.example` with non-secret local-dev placeholders is meant for Git.
- **Network binding:** All exposed service ports (`5432`, `29092`, `8080`, `8501`, `9000`, `9001`) bind strictly to **`127.0.0.1`** (loopback only — never `0.0.0.0` on host LAN).
- **Database least privilege:**
  - `supplypulse_reader` (used by Streamlit) has **`SELECT` only** on `gold`, `silver`, `ops`, zero superuser/create privileges, and `default_transaction_read_only = on`. Verified live: `INSERT` is rejected.
  - `supplypulse` is the local-dev owner role used by pipelines/Airflow; in production, split into separate per-service roles (`airflow_user`, `spark_writer`, `dbt_transformer`, `gx_reader`).
- **Docker socket exposure (Local-Dev Tradeoff):** Airflow mounts `/var/run/docker.sock` (`group_add: ["1001"]`) so tasks launch isolated sibling containers (`spark-job`, `tools-job`). **Do NOT expose `docker.sock` in multi-tenant production** — replace sibling `docker run` with `KubernetesPodOperator`, AWS ECS `RunTask`, or Amazon MWAA + EMR Serverless/Glue.
- **AWS IAM template (`infra/aws/iam-least-privilege-policy.json`):** Prefix-scoped `ListBucket`, `GetBucketLocation`, `PutObject`, `GetObject`, and multipart abort only. Zero `s3:*`, zero `DeleteObject`, zero `DeleteBucket`.

## 3. Clean-Clone Reproducibility Checklist
```bash
# 1. Clone repo inside WSL2 Ubuntu-24.04 (ext4 — ~10x faster than /mnt/c/ OneDrive!)
git clone <your-repo-url> ~/projects/supplypulse && cd ~/projects/supplypulse

# 2. Configure local environment file & generate a fresh Fernet key
cp .env.example .env
# Replace AIRFLOW_FERNET_KEY in .env with:
# python3 -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"

# 3. Create Python 3.12 virtualenv for local CLI/tests
python3 -m venv .venv
.venv/bin/pip install -r ingestion/requirements-phase2.txt -r quality/requirements-phase4.txt -r dbt_supplypulse/requirements-phase5.txt

# 4. Boot core + MinIO + Airflow + Streamlit profiles
docker compose --profile core --profile minio --profile airflow --profile app up -d --build

# 5. Build Spark & tools job images (transient; 0 MB idle)
docker compose --profile core --profile spark --profile tools build spark-job tools-job

# 6. Validate Phase 1-8
./scripts/validate_phase1.sh
docker exec supplypulse-airflow-scheduler airflow dags trigger supplypulse_end_to_end
```

> **Windows Note:** `01_init_schemas.sql` runs automatically on an empty `supplypulse_pg_data` volume; run `02_bronze_silver_tables.sql`, `03_dq_monitoring_tables.sql`, and `04_dashboard_readonly_role.sql` automatically via `/docker-entrypoint-initdb.d/` on fresh volumes (filenames are numbered `01`–`04` in order!).

## 4. Common Troubleshooting
- **`permission denied ... /var/run/docker.sock` in Ubuntu:** Reopen your terminal tab after enabling Docker Desktop WSL Integration so your shell picks up the `docker` group.
- **Slow `gx_runner.py` / OneDrive file contention:** Always run commands inside `~/projects/supplypulse` (WSL2 ext4), never `/mnt/c/.../OneDrive/...`.
- **Spark `CardinalityViolation` on repeated polls:** Resolved by in-batch `event_id` deduplication in `_upsert_silver_postgres()`.
- **`dbt` generic-test deprecations:** Resolved by nesting test params under `arguments:` on `dbt-core==1.12.8`.
- **MinIO Docker Hub pull error:** Resolved by pinning `cgr.dev/chainguard/minio@sha256:...`.
