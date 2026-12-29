"""Master End-to-End SupplyPulse DAG coordinating all 5 phase DAGs cleanly."""

from __future__ import annotations

from datetime import datetime, timezone

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from common import default_dag_args

with DAG(
    dag_id="supplypulse_end_to_end",
    description="End-to-end SupplyPulse orchestration: dual ingest -> Spark -> GX gate -> dbt Gold.",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule="0 */3 * * *",
    catchup=False,
    max_active_runs=1,
    params={"layer": "e2e_orchestrator"},
    default_args=default_dag_args(retries=0, retry_delay_s=5, timeout_m=30),
    tags=["supplypulse", "e2e"],
) as dag:
    trig_weather = TriggerDagRunOperator(
        task_id="trigger_weather_ingestion",
        trigger_dag_id="weather_ingestion",
        wait_for_completion=True,
        poke_interval=5,
        reset_dag_run=True,
    )

    trig_sim = TriggerDagRunOperator(
        task_id="trigger_simulated_events",
        trigger_dag_id="simulated_events_generation",
        conf={
            "scenario": "{{ dag_run.conf.get('scenario', 'normal') }}",
            "seed": "{{ dag_run.conf.get('seed', 303) }}",
            "shipments": "{{ dag_run.conf.get('shipments', 24) }}",
        },
        wait_for_completion=True,
        poke_interval=5,
        reset_dag_run=True,
    )

    trig_spark = TriggerDagRunOperator(
        task_id="trigger_bronze_silver_spark",
        trigger_dag_id="bronze_silver_processing",
        wait_for_completion=True,
        poke_interval=5,
        reset_dag_run=True,
    )

    trig_gx = TriggerDagRunOperator(
        task_id="trigger_quality_validation",
        trigger_dag_id="quality_validation",
        wait_for_completion=True,
        poke_interval=5,
        reset_dag_run=True,
    )

    trig_gold = TriggerDagRunOperator(
        task_id="trigger_gold_dbt",
        trigger_dag_id="gold_dbt_transformation",
        wait_for_completion=True,
        poke_interval=5,
        reset_dag_run=True,
    )

    [trig_weather, trig_sim] >> trig_spark >> trig_gx >> trig_gold
