"""DAG 4: Great Expectations Bronze & Silver data quality gates."""

from __future__ import annotations

from datetime import datetime, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator

from common import default_dag_args, docker_tools_cmd

with DAG(
    dag_id="quality_validation",
    description="Run GX 1.x Bronze & Silver suites, SQL invariants, Data Docs, and ops.dq_* persistence.",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"layer": "data_quality"},
    default_args=default_dag_args(retries=1, retry_delay_s=10, timeout_m=10),
    tags=["supplypulse", "quality", "great-expectations"],
) as dag:
    run_gx = BashOperator(
        task_id="run_great_expectations_gates",
        bash_command=docker_tools_cmd(
            "python -m quality.gx_runner "
            "--bronze-schema {{ dag_run.conf.get('bronze_schema', 'bronze') }} "
            "--silver-schema {{ dag_run.conf.get('silver_schema', 'silver') }}"
        ),
    )
