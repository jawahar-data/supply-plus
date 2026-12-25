"""Shared helpers for SupplyPulse Airflow 2.10.5 DAGs.

All credentials and runtime paths come strictly from environment variables.
Execution outcomes are recorded in PostgreSQL `ops.pipeline_runs`.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta, timezone
from typing import Any

import psycopg2

logger = logging.getLogger("supplypulse.dags")


def _pg_dsn() -> str:
    return (
        f"host={os.environ['POSTGRES_HOST']} "
        f"port={os.environ.get('POSTGRES_PORT', '5432')} "
        f"dbname={os.environ['POSTGRES_DB']} "
        f"user={os.environ['POSTGRES_USER']} "
        f"password={os.environ['POSTGRES_PASSWORD']}"
    )


def _run_key(context: dict[str, Any]) -> str:
    ti = context["ti"]
    return f"af-{ti.dag_id}-{ti.task_id}-{context['run_id']}-try{ti.try_number}"[:180]


def record_pipeline_run(context: dict[str, Any], status: str, notes: str = "") -> None:
    """Persist DAG task state safely into ops.pipeline_runs."""
    ti = context["ti"]
    layer = context.get("params", {}).get("layer", ti.dag_id)
    started = ti.start_date or datetime.now(timezone.utc)
    ended = datetime.now(timezone.utc) if status in {"success", "failed"} else None
    try:
        with psycopg2.connect(_pg_dsn()) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO ops.pipeline_runs (
                        run_id, dag_id, task_id, layer, started_at, ended_at,
                        status, rows_read, rows_written, rows_dlq, dq_passed, notes
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, 0, 0, 0, %s, %s)
                    ON CONFLICT (run_id) DO UPDATE SET
                        ended_at = EXCLUDED.ended_at,
                        status = EXCLUDED.status,
                        dq_passed = EXCLUDED.dq_passed,
                        notes = EXCLUDED.notes
                    """,
                    (
                        _run_key(context),
                        ti.dag_id,
                        ti.task_id,
                        str(layer),
                        started,
                        ended,
                        status,
                        True if status == "success" else False if status == "failed" else None,
                        (notes or f"try={ti.try_number} state={ti.state}")[:400],
                    ),
                )
            conn.commit()
    except Exception as exc:  # pragma: no cover - defensive callback logging
        logger.error("Failed writing ops.pipeline_runs: %s", exc)


def on_task_success(context: dict[str, Any]) -> None:
    record_pipeline_run(context, "success", f"try={context['ti'].try_number} completed")


def on_task_failure(context: dict[str, Any]) -> None:
    exc = context.get("exception")
    record_pipeline_run(context, "failed", f"try={context['ti'].try_number} error={exc}")


def on_task_retry(context: dict[str, Any]) -> None:
    exc = context.get("exception")
    record_pipeline_run(context, "failed", f"try={context['ti'].try_number} up_for_retry error={exc}")


def default_dag_args(retries: int = 2, retry_delay_s: int = 15, timeout_m: int = 10) -> dict[str, Any]:
    return {
        "owner": "supplypulse",
        "depends_on_past": False,
        "retries": retries,
        "retry_delay": timedelta(seconds=retry_delay_s),
        "execution_timeout": timedelta(minutes=timeout_m),
        "on_success_callback": on_task_success,
        "on_retry_callback": on_task_retry,
        "on_failure_callback": on_task_failure,
    }


def docker_tools_cmd(inner_cmd: str) -> str:
    """Build a sibling docker run command for the isolated Python 3.12 tools container."""
    host_repo = os.environ["HOST_REPO_PATH"]
    net = os.environ.get("DOCKER_NETWORK", "supplypulse_net")
    img = os.environ.get("TOOLS_IMAGE", "supplypulse/tools-job:3.12")
    backend = os.environ.get("STORAGE_BACKEND", "local").strip().lower()
    region = os.environ.get("AWS_REGION", "ap-south-1")
    endpoint = os.environ.get("S3_ENDPOINT_URL", "").strip()

    s3_env_flags = [
        f"-e STORAGE_BACKEND={backend}",
        f"-e S3_BUCKET={os.environ.get('S3_BUCKET', '')}",
        f"-e S3_PREFIX={os.environ.get('S3_PREFIX', 'supplypulse')}",
        f"-e AWS_REGION={region}",
    ]
    if backend == "minio":
        ep = endpoint or "http://minio:9000"
        s3_env_flags.append(f"-e S3_ENDPOINT_URL={ep}")
        key_var = "AWS_ACCESS_KEY_ID" if os.environ.get("AWS_ACCESS_KEY_ID") else "MINIO_ROOT_USER"
        sec_var = "AWS_SECRET_ACCESS_KEY" if os.environ.get("AWS_SECRET_ACCESS_KEY") else "MINIO_ROOT_PASSWORD"
        s3_env_flags.append(f'-e AWS_ACCESS_KEY_ID="${key_var}"')
        s3_env_flags.append(f'-e AWS_SECRET_ACCESS_KEY="${sec_var}"')
    elif backend == "s3":
        if endpoint:
            s3_env_flags.append(f"-e S3_ENDPOINT_URL={endpoint}")
        # Omit key env vars when blank so boto3 uses EC2 IAM Instance Role (IMDSv2).
        if os.environ.get("AWS_ACCESS_KEY_ID") and os.environ.get("AWS_SECRET_ACCESS_KEY"):
            s3_env_flags.append('-e AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID"')
            s3_env_flags.append('-e AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY"')

    s3_flags_str = " ".join(s3_env_flags)
    return (
        f"docker run --rm --network {net} "
        f"-e POSTGRES_HOST={os.environ['POSTGRES_HOST']} "
        f"-e POSTGRES_PORT={os.environ.get('POSTGRES_PORT', '5432')} "
        f"-e POSTGRES_DB={os.environ['POSTGRES_DB']} "
        f"-e POSTGRES_USER={os.environ['POSTGRES_USER']} "
        f'-e POSTGRES_PASSWORD="$POSTGRES_PASSWORD" '
        f"-e KAFKA_BOOTSTRAP_SERVERS={os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')} "
        f"-e DATA_ROOT=/opt/supplypulse/data "
        f"{s3_flags_str} "
        f"-v {host_repo}/config:/opt/supplypulse/config:ro "
        f"-v {host_repo}/ingestion:/opt/supplypulse/ingestion:ro "
        f"-v {host_repo}/processing:/opt/supplypulse/processing:ro "
        f"-v {host_repo}/quality:/opt/supplypulse/quality "
        f"-v {host_repo}/dbt_supplypulse:/opt/supplypulse/dbt_supplypulse "
        f"-v {host_repo}/data:/opt/supplypulse/data "
        f'--entrypoint /bin/bash {img} -ec "{inner_cmd}"'
    )


def docker_spark_cmd(inner_args: str, entrypoint: str | None = None) -> str:
    """Build a sibling docker run command for the PySpark 3.5.5 container."""
    host_repo = os.environ["HOST_REPO_PATH"]
    net = os.environ.get("DOCKER_NETWORK", "supplypulse_net")
    img = os.environ.get("SPARK_IMAGE", "supplypulse/spark-job:3.5.5")
    ep = f"--entrypoint {entrypoint} " if entrypoint else ""
    return (
        f"docker run --rm --network {net} "
        f"--memory=1536m --cpus=2.0 "
        f"-e STORAGE_BACKEND=local "
        f"-e DATA_ROOT=/opt/supplypulse/data "
        f"-e KAFKA_BOOTSTRAP_SERVERS={os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')} "
        f"-e POSTGRES_HOST={os.environ['POSTGRES_HOST']} "
        f"-e POSTGRES_PORT={os.environ.get('POSTGRES_PORT', '5432')} "
        f"-e POSTGRES_DB={os.environ['POSTGRES_DB']} "
        f"-e POSTGRES_USER={os.environ['POSTGRES_USER']} "
        f"-e POSTGRES_PASSWORD=\"$POSTGRES_PASSWORD\" "
        f"-e SPARK_DRIVER_MEMORY=1g "
        f"-v {host_repo}/config:/opt/supplypulse/config:ro "
        f"-v {host_repo}/ingestion:/opt/supplypulse/ingestion:ro "
        f"-v {host_repo}/processing:/opt/supplypulse/processing:ro "
        f"-v {host_repo}/scripts:/opt/supplypulse/scripts:ro "
        f"-v {host_repo}/data:/opt/supplypulse/data "
        f"{ep}{img} {inner_args}"
    )
