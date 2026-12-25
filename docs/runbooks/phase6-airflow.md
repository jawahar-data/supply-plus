# Phase 6 Runbook — Apache Airflow `2.10.5` Orchestration (`LocalExecutor`)

## 1. Architecture & Resource Design (16 GB RAM Laptop)
- **Airflow image:** `supplypulse/airflow:2.10.5-python3.12` (`apache/airflow:2.10.5-python3.12` + lightweight `docker.io` CLI).
- **Dependency isolation:** Sibling-container execution keeps Airflow `2.10.5` (SQLAlchemy `1.4`) completely isolated from:
  - `supplypulse/spark-job:3.5.5` (Python 3.12 + Java 17 + PySpark + Kafka JARs; **0 MB idle**)
  - `supplypulse/tools-job:3.12` (GX `1.25.0` + `dbt-core==1.12.8` + `dbt-postgres==1.11.0` + Kafka/Open-Meteo clients; **0 MB idle**)
- **Shared PostgreSQL:** Reuses `supplypulse-postgres` via `airflow_meta` schema (`options=-csearch_path%3Dairflow_meta`) — zero extra DB container.
- **Concurrency safeguards:** `LocalExecutor`, `PARALLELISM=4`, `MAX_ACTIVE_TASKS_PER_DAG=2`, `MAX_ACTIVE_RUNS_PER_DAG=1`, `WEBSERVER__WORKERS=1`, `LOAD_EXAMPLES=false`, plus single-slot Airflow Pool **`spark_pool` (`slots=1`)** preventing overlapping PySpark runs.
- **Credentials:** Environment variables only (`POSTGRES_*`, `AIRFLOW_ADMIN_*`, local generated `AIRFLOW_FERNET_KEY` inside gitignored `.env`).

## 2. DAGs (`dags/`)
| DAG ID | File | Schedule | Key Safeguards |
| --- | --- | --- | --- |
| `weather_ingestion` | `dag_weather_ingestion.py` | `*/30 * * * *` *(paused after tests)* | Retries=2, `ops.pipeline_runs` callbacks, Open-Meteo `real` / `real_derived` |
| `simulated_events_generation` | `dag_simulated_events.py` | Manual | Parameterized `scenario`, `seed`, `shipments`, `inject_bad_events` |
| `bronze_silver_processing` | `dag_bronze_silver_spark.py` | Manual | `spark_pool` (`1` slot), `max_active_runs=1`, checkpoint recovery + consistency check |
| `quality_validation` | `dag_quality_validation.py` | Manual | GX `1.25.0` + SQL invariants, persists `ops.dq_*`, exits `1` on blocking failure |
| `gold_dbt_transformation` | `dag_gold_dbt.py` | Manual | **Fail-closed DQ gate** (`check_blocking_dq_gate`) blocks Gold if DQ failed or crashed |
| `supplypulse_end_to_end` | `dag_supplypulse_e2e.py` | Manual | Orchestrates `[weather, simulated] -> spark -> quality -> gold` |

## 3. Bugs Caught & Hardened During Live Testing
1. **Airflow Spark invocation:** `supplypulse/spark-job:3.5.5` set `entrypoint:` in Compose rather than Dockerfile → passed `python -m processing.spark_jobs.bronze_silver_pipeline` explicitly in `dag_bronze_silver_spark.py`.
2. **Real in-batch `CardinalityViolation` in Postgres upsert:** Repeated Open-Meteo polls inside the same 15-min bucket produced duplicate `event_id` rows inside one Spark micro-batch → added in-batch deduplication (`latest wins`) in `_upsert_silver_postgres()`.
3. **Retry-attempt observability:** Airflow's `on_failure_callback` fires only on terminal failure → added `on_retry_callback` in `dags/common.py` so every intermediate `up_for_retry` attempt logs to `ops.pipeline_runs`.
4. **Fail-closed DQ gate:** Upgraded `check_blocking_dq_gate` in `dag_gold_dbt.py` to block Gold not only when `ops.dq_runs.overall_status == 'failed'`, but also when a `quality_validation` failure in `ops.pipeline_runs` is newer than the latest passing `ops.dq_runs` run.

## 4. Actual Phase 6 Test Results (`2026-12-24`)
| # | Test Scenario | Run ID | Actual Outcome |
| --- | --- | --- | --- |
| 1 | End-to-end DAG (`supplypulse_end_to_end`) | `p6r3_t1_e2e` | **`success`** (dual ingest → Spark → GX → dbt Gold) |
| 2 | Failed ingestion & automatic retry (`weather_ingestion`) | `p6r3_t2_wx_retry` | **`success`** (`try=1` failed in `airflow_meta.task_instance_history` → `try=2` succeeded) |
| 3 | Blocking DQ failure prevents Gold publication | `p6r5_t3_gx_fail` → `p6r5_t3_gold_blocked` | GX **`failed`** (`blocking_failed=2` on `dq_p6_b_ca2f6a`) → Gold **`failed`** (blocked!); `p6r5_t3_gx_restore` restored green |
| 4 | Interrupted Spark task & checkpoint recovery | `p6r5_t4_spark_recover` | **`success`** (`try=1` failed `--fail-before-silver`, `up_for_retry` logged → `try=2` recovered & consistency check passed) |
| 5 | Failed dbt build & retry | `p6r5_t5_dbt_retry` | **`success`** (`try=1` failed `up_for_retry` → `try=2` succeeded → `dbt_run` & `dbt_test` green) |
| 6 | Manual replay/backfill without duplicates | `p6r5_t6_replay` | **`success`** (`--mode replay` + consistency check passed with `0` duplicates) |
| 7 | Live resource snapshot (`docker stats --no-stream`) | Active orchestration | Webserver `779.3 MiB / 1 GiB`, Scheduler `490.6 MiB / 1.25 GiB`, Kafka `493.2 MiB / 1.25 GiB`, Postgres `55.38 MiB / 768 MiB` (**`~1.82 GiB` combined steady-state**; Spark adds `~475 MiB` transiently when running) |

## 5. Useful Commands (Inside `~/projects/supplypulse`)
```bash
# Start / stop Airflow alongside core services
docker compose --profile core --profile airflow up -d
docker compose --profile core --profile airflow stop airflow-webserver airflow-scheduler

# Airflow UI (loopback only)
# http://localhost:8080  (credentials from .env: AIRFLOW_ADMIN_USER / AIRFLOW_ADMIN_PASSWORD)

# Check DAG import health & pools
docker exec supplypulse-airflow-scheduler airflow dags list-import-errors
docker exec supplypulse-airflow-scheduler airflow pools list
```
