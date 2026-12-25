"""DAG 5: Gold layer dbt transformation & tests (strictly gated on passing quality checks)."""

from __future__ import annotations

import os
from datetime import datetime, timezone

import psycopg2
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from common import default_dag_args, docker_tools_cmd


def _verify_dq_gate(**context: object) -> None:
    """Block Gold publication if the latest recorded ops.dq_runs status is 'failed'."""
    conf = (context.get("dag_run").conf or {}) if context.get("dag_run") else {}  # type: ignore[union-attr]
    if conf.get("skip_dq_gate"):
        raise AirflowException("skip_dq_gate is disabled by SupplyPulse governance policy.")

    dsn = (
        f"host={os.environ['POSTGRES_HOST']} "
        f"port={os.environ.get('POSTGRES_PORT', '5432')} "
        f"dbname={os.environ['POSTGRES_DB']} "
        f"user={os.environ['POSTGRES_USER']} "
        f"password={os.environ['POSTGRES_PASSWORD']}"
    )
    with psycopg2.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT dq_run_id, overall_status, blocking_failed, ended_at "
                "FROM ops.dq_runs ORDER BY started_at DESC LIMIT 1;"
            )
            row = cur.fetchone()
            cur.execute(
                "SELECT run_id, ended_at FROM ops.pipeline_runs "
                "WHERE dag_id = 'quality_validation' AND status = 'failed' "
                "ORDER BY ended_at DESC NULLS LAST LIMIT 1;"
            )
            last_fail = cur.fetchone()

    if row is None:
        raise AirflowException("No quality validation run found in ops.dq_runs; blocking Gold build.")
    dq_run_id, status, blocking_failed, dq_ended_at = row
    if status == "failed" or int(blocking_failed) > 0:
        raise AirflowException(
            f"Blocking DQ gate triggered! Latest run {dq_run_id} status={status} blocking_failed={blocking_failed}."
        )
    if last_fail is not None and last_fail[1] is not None and dq_ended_at is not None and last_fail[1] > dq_ended_at:
        raise AirflowException(
            f"Fail-closed DQ gate! quality_validation failed ({last_fail[0]}) after last passing DQ run {dq_run_id}."
        )


def _maybe_fail_dbt_for_retry_test(**context: object) -> None:
    ti = context["ti"]  # type: ignore[index]
    conf = (context.get("dag_run").conf or {}) if context.get("dag_run") else {}  # type: ignore[union-attr]
    fail_try = conf.get("fail_dbt_on_try_number")
    if fail_try is not None and int(fail_try) == int(ti.try_number):
        raise AirflowException(f"Simulated dbt build failure on attempt {ti.try_number} for retry test.")


with DAG(
    dag_id="gold_dbt_transformation",
    description="Publish Gold dimensional marts & risk scores only after blocking DQ gates pass.",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"layer": "gold_dbt"},
    default_args=default_dag_args(retries=2, retry_delay_s=10, timeout_m=10),
    tags=["supplypulse", "gold", "dbt"],
) as dag:
    dq_gate = PythonOperator(
        task_id="check_blocking_dq_gate",
        python_callable=_verify_dq_gate,
    )

    dbt_seed = BashOperator(
        task_id="dbt_seed",
        bash_command=docker_tools_cmd("cd dbt_supplypulse && dbt seed --profiles-dir ."),
    )

    dbt_preflight = PythonOperator(
        task_id="dbt_preflight_check",
        python_callable=_maybe_fail_dbt_for_retry_test,
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=docker_tools_cmd(
            "cd dbt_supplypulse && dbt run --profiles-dir . "
            "{% if dag_run.conf.get('full_refresh', False) %}--full-refresh{% endif %}"
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=docker_tools_cmd("cd dbt_supplypulse && dbt test --profiles-dir ."),
    )

    dq_gate >> dbt_seed >> dbt_preflight >> dbt_run >> dbt_test
