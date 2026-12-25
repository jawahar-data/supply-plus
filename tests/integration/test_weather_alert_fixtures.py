"""Phase 5 pre-check: validate GX weather_alerts rules using labeled synthetic fixtures.

Runs against an isolated temporary PostgreSQL schema (`dq_tmp_walrt_*`) so real
`silver.weather_alerts` (0 rows during calm weather) is never polluted with fake alerts.
"""

from __future__ import annotations

import os
import uuid
from contextlib import contextmanager
from typing import Iterator

import psycopg2

from quality.gx_runner import run_quality_gates
from quality.suites import get_suite_specs


def _dsn() -> str:
    return (
        f"host={os.environ.get('POSTGRES_HOST', 'localhost')} "
        f"port={os.environ.get('POSTGRES_PORT', '5432')} "
        f"dbname={os.environ.get('POSTGRES_DB', 'supplypulse')} "
        f"user={os.environ.get('POSTGRES_USER', 'supplypulse')} "
        f"password={os.environ.get('POSTGRES_PASSWORD', 'change_me_local_dev_only')}"
    )


@contextmanager
def temp_alert_schemas() -> Iterator[tuple[str, str, psycopg2.extensions.connection]]:
    suffix = uuid.uuid4().hex[:6]
    b_schema = f"dq_tmp_wb_{suffix}"
    s_schema = f"dq_tmp_ws_{suffix}"
    conn = psycopg2.connect(_dsn())
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA {b_schema};")
            cur.execute(f"CREATE SCHEMA {s_schema};")
            cur.execute(f"CREATE TABLE {b_schema}.raw_events (LIKE bronze.raw_events INCLUDING DEFAULTS);")
            cur.execute(f"INSERT INTO {b_schema}.raw_events SELECT * FROM bronze.raw_events LIMIT 5;")
            for table in [
                "weather_observations",
                "weather_alerts",
                "shipment_events",
                "inventory_snapshots",
                "supplier_events",
                "warehouse_events",
            ]:
                cur.execute(f"CREATE TABLE {s_schema}.{table} (LIKE silver.{table} INCLUDING DEFAULTS);")
        yield b_schema, s_schema, conn
    finally:
        with conn.cursor() as cur:
            cur.execute(f"DROP SCHEMA IF EXISTS {b_schema} CASCADE;")
            cur.execute(f"DROP SCHEMA IF EXISTS {s_schema} CASCADE;")
        conn.close()


def _alert_only_specs() -> list:
    return [s for s in get_suite_specs() if s.table_name == "weather_alerts"]


def test_weather_alert_gx_rules_pass_valid_synthetic_fixture() -> None:
    with temp_alert_schemas() as (b_schema, s_schema, conn):
        with conn.cursor() as cur:
            cur.execute(
                f"""
                INSERT INTO {s_schema}.weather_alerts (
                    event_id, alert_id, schema_version, data_origin, source_provider,
                    location_id, hub_name, country, hub_lat, hub_lon,
                    event_type, severity, headline, trigger_metric, trigger_value,
                    threshold_value, effective_at, expires_at, ingested_at, event_date, batch_id
                ) VALUES (
                    'syn-walrt-001', 'syn-walrt-001', '1.0', 'real_derived', 'open_meteo_derived',
                    'HUB-MAA', 'Chennai Port & Automotive Corridor', 'IN', 13.0827, 80.2707,
                    'high_wind', 'severe', 'SYNTHETIC FIXTURE: severe wind at Chennai',
                    'wind_gust_kmh', 82.0, 75.0,
                    NOW() - INTERVAL '1 hour', NOW() + INTERVAL '2 hours',
                    NOW(), CURRENT_DATE, 'synthetic-fixture'
                );
                """
            )
        summary = run_quality_gates(
            bronze_schema=b_schema,
            silver_schema=s_schema,
            persist=False,
            build_docs=False,
            specs=_alert_only_specs(),
        )
        assert summary["blocking_failed"] == 0, f"Unexpected failures: {summary['failures']}"
        assert summary["status"] == "passed"


def test_weather_alert_gx_rules_catch_invalid_synthetic_fixture() -> None:
    with temp_alert_schemas() as (b_schema, s_schema, conn):
        with conn.cursor() as cur:
            # Duplicate event_id, wrong data_origin, unknown hub, invalid severity, expires < effective
            cur.execute(
                f"""
                INSERT INTO {s_schema}.weather_alerts (
                    event_id, alert_id, schema_version, data_origin, source_provider,
                    location_id, hub_name, country, hub_lat, hub_lon,
                    event_type, severity, headline, trigger_metric, trigger_value,
                    threshold_value, effective_at, expires_at, ingested_at, event_date, batch_id
                ) VALUES
                (
                    'syn-bad-001', 'syn-bad-001', '1.0', 'simulated', 'open_meteo_derived',
                    'HUB-ZZZ', 'Unknown', 'XX', 0.0, 0.0,
                    'high_wind', 'catastrophic', 'SYNTHETIC BAD FIXTURE 1',
                    'wind_gust_kmh', 99.0, 75.0,
                    NOW() - INTERVAL '1 hour', NOW() - INTERVAL '3 hours',
                    NOW(), CURRENT_DATE, 'synthetic-fixture'
                ),
                (
                    'syn-bad-001', 'syn-bad-002', '1.0', 'real_derived', 'open_meteo_derived',
                    'HUB-MAA', 'Chennai', 'IN', 13.0827, 80.2707,
                    'heavy_rain', 'moderate', 'SYNTHETIC BAD FIXTURE 2 (dup id)',
                    'precip_mm', 20.0, 15.0,
                    NOW() - INTERVAL '1 hour', NOW() + INTERVAL '2 hours',
                    NOW(), CURRENT_DATE, 'synthetic-fixture'
                );
                """
            )
        summary = run_quality_gates(
            bronze_schema=b_schema,
            silver_schema=s_schema,
            persist=False,
            build_docs=False,
            specs=_alert_only_specs(),
        )
        assert summary["status"] == "failed"
        failed_names = {f["expectation_type"] for f in summary["failures"] if f["severity"] == "blocking"}
        assert "expect_column_values_to_be_unique" in failed_names
        assert "expect_column_values_to_be_in_set" in failed_names
        assert "alert_expires_after_effective" in failed_names
