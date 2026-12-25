"""Integration tests for Phase 4 Great Expectations & SQL invariant quality gates.

Uses an isolated temporary PostgreSQL schema clone (`dq_test_tmp_bronze`, `dq_test_tmp_silver`)
for negative-path fault injection so real Bronze/Silver data is never mutated.
"""

from __future__ import annotations

import os
import uuid
from contextlib import contextmanager
from typing import Iterator

import psycopg2
import pytest

from quality.gx_runner import run_quality_gates


def _dsn() -> str:
    return (
        f"host={os.environ.get('POSTGRES_HOST', 'localhost')} "
        f"port={os.environ.get('POSTGRES_PORT', '5432')} "
        f"dbname={os.environ.get('POSTGRES_DB', 'supplypulse')} "
        f"user={os.environ.get('POSTGRES_USER', 'supplypulse')} "
        f"password={os.environ.get('POSTGRES_PASSWORD', 'change_me_local_dev_only')}"
    )


@contextmanager
def cloned_schemas() -> Iterator[tuple[str, str, psycopg2.extensions.connection]]:
    suffix = uuid.uuid4().hex[:6]
    b_schema = f"dq_tmp_b_{suffix}"
    s_schema = f"dq_tmp_s_{suffix}"
    conn = psycopg2.connect(_dsn())
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA {b_schema};")
            cur.execute(f"CREATE SCHEMA {s_schema};")
            cur.execute(f"CREATE TABLE {b_schema}.raw_events AS SELECT * FROM bronze.raw_events;")
            for table in [
                "weather_observations",
                "weather_alerts",
                "shipment_events",
                "inventory_snapshots",
                "supplier_events",
                "warehouse_events",
            ]:
                cur.execute(f"CREATE TABLE {s_schema}.{table} AS SELECT * FROM silver.{table};")
        yield b_schema, s_schema, conn
    finally:
        with conn.cursor() as cur:
            cur.execute(f"DROP SCHEMA IF EXISTS {b_schema} CASCADE;")
            cur.execute(f"DROP SCHEMA IF EXISTS {s_schema} CASCADE;")
        conn.close()


def _failure_keys(summary: dict[str, object]) -> set[tuple[str, str, str]]:
    return {
        (f["table_name"], f["expectation_type"], f["severity"])  # type: ignore[index]
        for f in summary["failures"]  # type: ignore[attr-defined]
    }


def test_live_bronze_and_silver_pass_all_blocking_expectations() -> None:
    summary = run_quality_gates(
        bronze_schema="bronze",
        silver_schema="silver",
        persist=False,
        build_docs=False,
    )
    assert summary["blocking_failed"] == 0, f"Unexpected blocking failures: {summary['failures']}"
    assert summary["status"] in {"passed", "passed_with_warnings"}


def test_negative_fault_injection_catches_all_critical_defects() -> None:
    with cloned_schemas() as (b_schema, s_schema, conn):
        with conn.cursor() as cur:
            # 1. Duplicate event_id in shipments
            cur.execute(
                f"INSERT INTO {s_schema}.shipment_events SELECT * FROM {s_schema}.shipment_events LIMIT 1;"
            )
            # 2. Invalid quantity, bad data_origin, bad event_type, bad FK supplier/hub,
            #    invalid coordinates, future-dated event_ts & ETA inconsistency
            cur.execute(
                f"""
                INSERT INTO {s_schema}.shipment_events (
                    event_id, schema_version, data_origin, simulation_seed, scenario,
                    shipment_id, route_id, origin_location_id, dest_location_id,
                    supplier_id, warehouse_id, sku_id, quantity, event_type, carrier,
                    planned_eta_ts, estimated_eta_ts, delay_minutes,
                    current_lat, current_lon, nearest_location_id, nearest_hub_name,
                    nearest_hub_distance_km, event_ts, ingested_at, event_date, batch_id
                ) VALUES (
                    'fault-shp-1', '1.0', 'real', 42, 'normal',
                    NULL, 'RT-INVALID', 'HUB-ZZZ', 'HUB-MAA',
                    'SUP-FAKE-99', 'WH-MAA-01', 'SEMI-MCU-32', -10, 'teleported', 'BadCarrier',
                    NOW(), NOW() - INTERVAL '3 hours', 120,
                    123.4, -250.0, 'HUB-MAA', 'Chennai',
                    10.0, NOW() + INTERVAL '2 days', NOW(), CURRENT_DATE, 'fault-batch'
                );
                """
            )
            # 3. Broken inventory arithmetic (available_qty != on_hand - reserved)
            cur.execute(
                f"""
                UPDATE {s_schema}.inventory_snapshots
                SET available_qty = on_hand_qty + 999
                WHERE event_id = (SELECT event_id FROM {s_schema}.inventory_snapshots LIMIT 1);
                """
            )

        summary = run_quality_gates(
            bronze_schema=b_schema,
            silver_schema=s_schema,
            persist=False,
            build_docs=False,
        )
        assert summary["status"] == "failed"
        assert summary["blocking_failed"] >= 8

        keys = _failure_keys(summary)
        failed_exp_names = {k[1] for k in keys if k[2] == "blocking"}

        # Duplicate event_id
        assert "expect_column_values_to_be_unique" in failed_exp_names
        # Null required field (shipment_id)
        assert "expect_column_values_to_not_be_null" in failed_exp_names
        # Invalid enums / provenance / referential integrity
        assert "expect_column_values_to_be_in_set" in failed_exp_names
        # Negative quantity & invalid lat/lon coordinates
        assert "expect_column_values_to_be_between" in failed_exp_names
        # Future-dated event_ts
        assert "no_future_event_ts" in failed_exp_names
        # ETA delay inconsistency
        assert "eta_delay_consistency" in failed_exp_names
        # Broken inventory arithmetic
        assert "available_qty_arithmetic" in failed_exp_names
