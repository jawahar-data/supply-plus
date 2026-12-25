"""SQL invariant checks complementing Great Expectations for temporal & cross-column rules."""

from __future__ import annotations

from typing import Any


def run_sql_invariants(
    conn: Any,
    bronze_schema: str,
    silver_schema: str,
) -> list[dict[str, Any]]:
    """Evaluate future-dated timestamp, composite-key, ETA, and inventory arithmetic checks."""
    checks: list[tuple[str, str, str, str, str, str, str]] = [
        # (suite_name, layer, table_name, check_name, column_name, severity, sql_count_violations)
        (
            "bronze_sql_invariants",
            "bronze",
            "raw_events",
            "no_duplicate_kafka_coordinates",
            "source_topic,kafka_partition,kafka_offset",
            "blocking",
            f"SELECT COUNT(*) FROM (SELECT source_topic, kafka_partition, kafka_offset FROM {bronze_schema}.raw_events GROUP BY 1,2,3 HAVING COUNT(*) > 1) t",
        ),
        (
            "bronze_sql_invariants",
            "bronze",
            "raw_events",
            "no_future_ingested_at",
            "ingested_at",
            "blocking",
            f"SELECT COUNT(*) FROM {bronze_schema}.raw_events WHERE ingested_at > NOW() + INTERVAL '5 minutes'",
        ),
        (
            "silver_sql_invariants",
            "silver",
            "weather_observations",
            "no_future_observed_at",
            "observed_at",
            "blocking",
            f"SELECT COUNT(*) FROM {silver_schema}.weather_observations WHERE observed_at > NOW() + INTERVAL '5 minutes'",
        ),
        (
            "silver_sql_invariants",
            "silver",
            "weather_alerts",
            "alert_expires_after_effective",
            "effective_at,expires_at",
            "blocking",
            f"SELECT COUNT(*) FROM {silver_schema}.weather_alerts WHERE expires_at < effective_at",
        ),
        (
            "silver_sql_invariants",
            "silver",
            "shipment_events",
            "no_future_event_ts",
            "event_ts",
            "blocking",
            f"SELECT COUNT(*) FROM {silver_schema}.shipment_events WHERE event_ts > NOW() + INTERVAL '5 minutes'",
        ),
        (
            "silver_sql_invariants",
            "silver",
            "shipment_events",
            "eta_delay_consistency",
            "planned_eta_ts,estimated_eta_ts,delay_minutes",
            "blocking",
            f"SELECT COUNT(*) FROM {silver_schema}.shipment_events WHERE delay_minutes > 0 AND estimated_eta_ts < planned_eta_ts",
        ),
        (
            "silver_sql_invariants",
            "silver",
            "inventory_snapshots",
            "no_future_snapshot_ts",
            "snapshot_ts",
            "blocking",
            f"SELECT COUNT(*) FROM {silver_schema}.inventory_snapshots WHERE snapshot_ts > NOW() + INTERVAL '5 minutes'",
        ),
        (
            "silver_sql_invariants",
            "silver",
            "inventory_snapshots",
            "available_qty_arithmetic",
            "on_hand_qty,reserved_qty,available_qty",
            "blocking",
            f"SELECT COUNT(*) FROM {silver_schema}.inventory_snapshots WHERE available_qty <> (on_hand_qty - reserved_qty)",
        ),
        (
            "silver_sql_invariants",
            "silver",
            "supplier_events",
            "no_future_event_ts",
            "event_ts",
            "blocking",
            f"SELECT COUNT(*) FROM {silver_schema}.supplier_events WHERE event_ts > NOW() + INTERVAL '5 minutes'",
        ),
        (
            "silver_sql_invariants",
            "silver",
            "warehouse_events",
            "no_future_event_ts",
            "event_ts",
            "blocking",
            f"SELECT COUNT(*) FROM {silver_schema}.warehouse_events WHERE event_ts > NOW() + INTERVAL '5 minutes'",
        ),
    ]

    results: list[dict[str, Any]] = []
    with conn.cursor() as cur:
        for suite_name, layer, table_name, check_name, column_name, severity, sql in checks:
            cur.execute(sql)
            violations = int(cur.fetchone()[0])
            results.append(
                {
                    "suite_name": suite_name,
                    "layer": layer,
                    "table_name": table_name,
                    "check_engine": "sql_invariant",
                    "expectation_type": check_name,
                    "column_name": column_name,
                    "severity": severity,
                    "success": violations == 0,
                    "observed_value": f"violations={violations}",
                    "unexpected_count": violations,
                    "details": sql,
                }
            )
    return results
