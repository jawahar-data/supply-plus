"""DAG 1: Real Open-Meteo weather ingestion across 10 India/APAC hubs."""

from __future__ import annotations

from datetime import datetime, timezone

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from common import default_dag_args, docker_tools_cmd


def _maybe_fault_inject(**context: object) -> None:
    ti = context["ti"]  # type: ignore[index]
    conf = (context.get("dag_run").conf or {}) if context.get("dag_run") else {}  # type: ignore[union-attr]
    fail_try = conf.get("fail_on_try_number")
    if fail_try is not None and int(fail_try) == int(ti.try_number):
        raise AirflowException(f"Simulated ingestion failure on attempt {ti.try_number} for retry test.")


with DAG(
    dag_id="weather_ingestion",
    description="Fetch REAL Open-Meteo observations & derived alerts for 10 India/APAC hubs.",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule="*/30 * * * *",
    catchup=False,
    max_active_runs=1,
    params={"layer": "ingestion_weather"},
    default_args=default_dag_args(retries=2, retry_delay_s=10, timeout_m=5),
    tags=["supplypulse", "ingestion", "real-weather"],
) as dag:
    preflight = PythonOperator(
        task_id="preflight_check",
        python_callable=_maybe_fault_inject,
    )

    collect_weather = BashOperator(
        task_id="collect_open_meteo_weather",
        bash_command=docker_tools_cmd(
            "python -m ingestion.weather_collector.collector --bootstrap-servers kafka:9092"
        ),
    )

    preflight >> collect_weather
