"""DAG 6: Archive Bronze & Silver Parquet datasets to MinIO or AWS S3 with integrity checks."""

from __future__ import annotations

from datetime import datetime, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator

from common import default_dag_args, docker_tools_cmd

with DAG(
    dag_id="s3_archive_parquet",
    description="Archive partitioned Bronze/Silver Parquet to MinIO/AWS S3 and verify SHA-256 integrity.",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"layer": "s3_archive"},
    default_args=default_dag_args(retries=2, retry_delay_s=15, timeout_m=15),
    tags=["supplypulse", "storage", "s3-archive"],
) as dag:
    archive_task = BashOperator(
        task_id="archive_bronze_silver_to_s3",
        bash_command=docker_tools_cmd(
            "python -m processing.s3_archiver "
            "{% if dag_run.conf.get('simulate_interrupt_suffix') and ti.try_number == 1 %}"
            "--simulate-interrupt-suffix {{ dag_run.conf['simulate_interrupt_suffix'] }}"
            "{% endif %}"
        ),
    )

    verify_task = BashOperator(
        task_id="verify_s3_archive_integrity",
        bash_command=docker_tools_cmd("python -m processing.s3_archiver --verify-only"),
    )

    archive_task >> verify_task
