"""DAG 2: Deterministic simulated automotive electronics event generation."""

from __future__ import annotations

from datetime import datetime, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator

from common import default_dag_args, docker_tools_cmd

with DAG(
    dag_id="simulated_events_generation",
    description="Generate seeded SIMULATED shipment, inventory, supplier & warehouse events.",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "layer": "ingestion_simulated",
        "scenario": "normal",
        "seed": 42,
        "shipments": 24,
        "inject_bad_events": 0,
    },
    default_args=default_dag_args(retries=2, retry_delay_s=10, timeout_m=5),
    tags=["supplypulse", "ingestion", "simulated"],
) as dag:
    emit_events = BashOperator(
        task_id="emit_simulated_automotive_events",
        bash_command=docker_tools_cmd(
            "python -m ingestion.event_simulator.simulator "
            "--bootstrap-servers kafka:9092 "
            "--seed {{ dag_run.conf.get('seed', params.seed) }} "
            "--scenario {{ dag_run.conf.get('scenario', params.scenario) }} "
            "--shipments {{ dag_run.conf.get('shipments', params.shipments) }} "
            "--inject-bad-events {{ dag_run.conf.get('inject_bad_events', params.inject_bad_events) }}"
        ),
    )
