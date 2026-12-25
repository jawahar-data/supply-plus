"""DAG 3: PySpark local[2] Bronze & Silver processing (strictly non-overlapping via spark_pool)."""

from __future__ import annotations

from datetime import datetime, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator

from common import default_dag_args, docker_spark_cmd

with DAG(
    dag_id="bronze_silver_processing",
    description="Run checkpointed PySpark Bronze/Silver/DLQ stream job with single-slot spark_pool.",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"layer": "bronze_silver"},
    default_args=default_dag_args(retries=2, retry_delay_s=15, timeout_m=15),
    tags=["supplypulse", "spark", "bronze-silver"],
) as dag:
    run_spark = BashOperator(
        task_id="run_spark_bronze_silver",
        pool="spark_pool",
        bash_command=docker_spark_cmd(
            "python -m processing.spark_jobs.bronze_silver_pipeline "
            "--mode {{ dag_run.conf.get('mode', 'stream') }} "
            "{% if dag_run.conf.get('fail_before_silver', False) and ti.try_number == 1 %}--fail-before-silver{% endif %}"
        ),
    )

    verify_consistency = BashOperator(
        task_id="verify_parquet_postgres_consistency",
        pool="spark_pool",
        bash_command=docker_spark_cmd(
            "/opt/supplypulse/scripts/verify_phase3_consistency.py",
            entrypoint="python",
        ),
    )

    run_spark >> verify_consistency
