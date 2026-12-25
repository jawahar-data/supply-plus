"""Verify Phase 3 Parquet <-> PostgreSQL consistency, deduplication, enrichment & DLQ state."""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import psycopg2
from confluent_kafka import Consumer, TopicPartition

from processing.contracts import TOPIC_TO_SILVER_TABLE
from processing.storage import StorageConfig


def _pg_dsn() -> str:
    return (
        f"host={os.environ.get('POSTGRES_HOST', 'postgres')} "
        f"port={os.environ.get('POSTGRES_PORT', '5432')} "
        f"dbname={os.environ.get('POSTGRES_DB', 'supplypulse')} "
        f"user={os.environ.get('POSTGRES_USER', 'supplypulse')} "
        f"password={os.environ.get('POSTGRES_PASSWORD', 'change_me_local_dev_only')}"
    )


def _parquet_row_count(spark: object, path: Path) -> int:
    if not path.exists() or not any(path.rglob("*.parquet")):
        return 0
    return spark.read.parquet(path.as_uri()).count()  # type: ignore[attr-defined]


def _kafka_topic_count(bootstrap: str, topic: str) -> int:
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": "supplypulse-phase3-verifier-readonly",
            "enable.auto.commit": False,
        }
    )
    total = 0
    try:
        meta = consumer.list_topics(timeout=10.0)
        tmeta = meta.topics.get(topic)
        if not tmeta:
            return 0
        for pid in tmeta.partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, pid), timeout=10.0)
            total += max(0, high - low)
    finally:
        consumer.close()
    return total


def main() -> int:
    from pyspark.sql import SparkSession

    storage = StorageConfig.from_env()
    spark = (
        SparkSession.builder.appName("SupplyPulsePhase3Verify")
        .master("local[1]")
        .config("spark.driver.memory", "512m")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    failures: list[str] = []
    report: dict[str, object] = {"layers": {}, "dlq": {}, "geo_enrichment": {}, "pipeline_runs": []}

    try:
        with psycopg2.connect(_pg_dsn()) as conn:
            with conn.cursor() as cur:
                # 1. Bronze consistency
                cur.execute("SELECT COUNT(*) FROM bronze.raw_events;")
                pg_bronze = cur.fetchone()[0]
                pq_bronze = _parquet_row_count(spark, storage.local_dataset_path("bronze", "raw_events"))
                cur.execute(
                    "SELECT COUNT(*) FROM (SELECT source_topic, kafka_partition, kafka_offset, COUNT(*) c "
                    "FROM bronze.raw_events GROUP BY 1,2,3 HAVING COUNT(*) > 1) d;"
                )
                bronze_dupes = cur.fetchone()[0]
                report["layers"]["bronze.raw_events"] = {
                    "postgres": pg_bronze,
                    "parquet": pq_bronze,
                    "duplicates": bronze_dupes,
                }
                if pg_bronze != pq_bronze or bronze_dupes > 0:
                    failures.append(f"bronze.raw_events mismatch pg={pg_bronze} pq={pq_bronze} dupes={bronze_dupes}")

                # 2. Silver tables consistency
                for table in TOPIC_TO_SILVER_TABLE.values():
                    cur.execute(f"SELECT COUNT(*) FROM silver.{table};")
                    pg_cnt = cur.fetchone()[0]
                    pq_cnt = _parquet_row_count(spark, storage.local_dataset_path("silver", table))
                    cur.execute(
                        f"SELECT COUNT(*) FROM (SELECT event_id FROM silver.{table} "
                        "GROUP BY event_id HAVING COUNT(*) > 1) d;"
                    )
                    dupes = cur.fetchone()[0]
                    report["layers"][f"silver.{table}"] = {
                        "postgres": pg_cnt,
                        "parquet": pq_cnt,
                        "duplicates": dupes,
                    }
                    if pg_cnt != pq_cnt or dupes > 0:
                        failures.append(f"silver.{table} mismatch pg={pg_cnt} pq={pq_cnt} dupes={dupes}")

                # 3. Geospatial enrichment check on Silver shipments
                cur.execute(
                    "SELECT COUNT(*), COUNT(nearest_location_id), MIN(nearest_hub_distance_km), "
                    "MAX(nearest_hub_distance_km) FROM silver.shipment_events;"
                )
                total_shp, geo_non_null, min_km, max_km = cur.fetchone()
                report["geo_enrichment"] = {
                    "shipments_total": total_shp,
                    "nearest_hub_populated": geo_non_null,
                    "min_distance_km": min_km,
                    "max_distance_km": max_km,
                }
                if total_shp != geo_non_null:
                    failures.append(f"Geo enrichment incomplete: {geo_non_null}/{total_shp}")

                # 4. DLQ consistency
                cur.execute("SELECT COUNT(*) FROM ops.dlq_records;")
                pg_dlq = cur.fetchone()[0]
                pq_dlq = _parquet_row_count(spark, storage.local_dataset_path("bronze", "dlq_events"))
                kafka_dlq = _kafka_topic_count(
                    os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
                    "dlq.events",
                )
                report["dlq"] = {"postgres": pg_dlq, "parquet": pq_dlq, "kafka_topic": kafka_dlq}

                # 5. Recent pipeline run log
                cur.execute(
                    "SELECT run_id, status, rows_read, rows_written, rows_dlq, notes "
                    "FROM ops.pipeline_runs ORDER BY started_at DESC LIMIT 8;"
                )
                for row in cur.fetchall():
                    report["pipeline_runs"].append(
                        {
                            "run_id": row[0],
                            "status": row[1],
                            "rows_read": row[2],
                            "rows_written": row[3],
                            "rows_dlq": row[4],
                            "notes": row[5],
                        }
                    )
    finally:
        spark.stop()

    print(json.dumps(report, indent=2))
    if failures:
        print(f"[FAIL] {failures}", file=sys.stderr)
        return 1
    print("[PASS] Parquet and PostgreSQL counts match with 0 duplicates and complete geo enrichment.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
