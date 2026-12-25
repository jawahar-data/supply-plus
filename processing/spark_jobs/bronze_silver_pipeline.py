"""PySpark local[2] Bronze -> Silver -> DLQ Pipeline for SupplyPulse (Phase 3).

Modes:
  - stream (default): Spark Structured Streaming with checkpointLocation + trigger(availableNow=True).
    Commits Kafka offsets only after Bronze, Silver, and DLQ writes succeed (crash-recoverable).
  - replay: Batch-reads Kafka earliest..latest through the exact same idempotent dedupe/upsert
    path to prove 0 duplicate rows across Parquet and PostgreSQL.

Storage abstraction:
  Uses processing.storage.StorageConfig (STORAGE_BACKEND=local today; minio/s3 in Phase 8).
"""

from __future__ import annotations

import argparse
import os
import resource
import shutil
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ingestion.common import (
    KafkaEventPublisher,
    SchemaRegistry,
    load_hubs,
    setup_logger,
    to_utc_iso,
    utc_now,
)
from processing.contracts import SOURCE_TOPICS, TOPIC_TO_SILVER_TABLE, classify_kafka_record
from processing.storage import StorageConfig

BRONZE_SCHEMA = T.StructType(
    [
        T.StructField("source_topic", T.StringType(), False),
        T.StructField("kafka_partition", T.IntegerType(), False),
        T.StructField("kafka_offset", T.LongType(), False),
        T.StructField("event_id", T.StringType(), True),
        T.StructField("kafka_key", T.StringType(), True),
        T.StructField("kafka_ts", T.StringType(), True),
        T.StructField("ingested_at", T.StringType(), False),
        T.StructField("data_origin", T.StringType(), False),
        T.StructField("schema_version", T.StringType(), True),
        T.StructField("is_valid", T.BooleanType(), False),
        T.StructField("raw_text", T.StringType(), False),
        T.StructField("raw_payload_json", T.StringType(), True),
        T.StructField("batch_id", T.StringType(), False),
        T.StructField("ingest_date", T.StringType(), False),
    ]
)

SILVER_SCHEMAS: dict[str, T.StructType] = {
    "weather_observations": T.StructType(
        [
            T.StructField("event_id", T.StringType(), False),
            T.StructField("schema_version", T.StringType(), False),
            T.StructField("data_origin", T.StringType(), False),
            T.StructField("source_provider", T.StringType(), False),
            T.StructField("location_id", T.StringType(), False),
            T.StructField("hub_name", T.StringType(), False),
            T.StructField("country", T.StringType(), False),
            T.StructField("lat", T.DoubleType(), False),
            T.StructField("lon", T.DoubleType(), False),
            T.StructField("observed_at", T.StringType(), False),
            T.StructField("ingested_at", T.StringType(), False),
            T.StructField("temp_c", T.DoubleType(), True),
            T.StructField("relative_humidity_pct", T.DoubleType(), True),
            T.StructField("wind_speed_kmh", T.DoubleType(), True),
            T.StructField("wind_gust_kmh", T.DoubleType(), True),
            T.StructField("precip_mm", T.DoubleType(), True),
            T.StructField("pressure_msl_hpa", T.DoubleType(), True),
            T.StructField("weather_code", T.IntegerType(), True),
            T.StructField("severity_hint", T.StringType(), False),
            T.StructField("event_date", T.StringType(), False),
            T.StructField("batch_id", T.StringType(), False),
        ]
    ),
    "weather_alerts": T.StructType(
        [
            T.StructField("event_id", T.StringType(), False),
            T.StructField("alert_id", T.StringType(), False),
            T.StructField("schema_version", T.StringType(), False),
            T.StructField("data_origin", T.StringType(), False),
            T.StructField("source_provider", T.StringType(), False),
            T.StructField("location_id", T.StringType(), False),
            T.StructField("hub_name", T.StringType(), True),
            T.StructField("country", T.StringType(), True),
            T.StructField("hub_lat", T.DoubleType(), True),
            T.StructField("hub_lon", T.DoubleType(), True),
            T.StructField("event_type", T.StringType(), False),
            T.StructField("severity", T.StringType(), False),
            T.StructField("headline", T.StringType(), False),
            T.StructField("trigger_metric", T.StringType(), False),
            T.StructField("trigger_value", T.DoubleType(), False),
            T.StructField("threshold_value", T.DoubleType(), False),
            T.StructField("effective_at", T.StringType(), False),
            T.StructField("expires_at", T.StringType(), False),
            T.StructField("ingested_at", T.StringType(), False),
            T.StructField("event_date", T.StringType(), False),
            T.StructField("batch_id", T.StringType(), False),
        ]
    ),
    "shipment_events": T.StructType(
        [
            T.StructField("event_id", T.StringType(), False),
            T.StructField("schema_version", T.StringType(), False),
            T.StructField("data_origin", T.StringType(), False),
            T.StructField("simulation_seed", T.IntegerType(), False),
            T.StructField("scenario", T.StringType(), False),
            T.StructField("shipment_id", T.StringType(), False),
            T.StructField("route_id", T.StringType(), False),
            T.StructField("origin_location_id", T.StringType(), False),
            T.StructField("dest_location_id", T.StringType(), False),
            T.StructField("supplier_id", T.StringType(), False),
            T.StructField("warehouse_id", T.StringType(), False),
            T.StructField("sku_id", T.StringType(), False),
            T.StructField("quantity", T.IntegerType(), False),
            T.StructField("event_type", T.StringType(), False),
            T.StructField("carrier", T.StringType(), False),
            T.StructField("planned_eta_ts", T.StringType(), False),
            T.StructField("estimated_eta_ts", T.StringType(), False),
            T.StructField("delay_minutes", T.IntegerType(), False),
            T.StructField("current_lat", T.DoubleType(), False),
            T.StructField("current_lon", T.DoubleType(), False),
            T.StructField("nearest_location_id", T.StringType(), False),
            T.StructField("nearest_hub_name", T.StringType(), False),
            T.StructField("nearest_hub_distance_km", T.DoubleType(), False),
            T.StructField("event_ts", T.StringType(), False),
            T.StructField("ingested_at", T.StringType(), False),
            T.StructField("event_date", T.StringType(), False),
            T.StructField("batch_id", T.StringType(), False),
        ]
    ),
    "inventory_snapshots": T.StructType(
        [
            T.StructField("event_id", T.StringType(), False),
            T.StructField("schema_version", T.StringType(), False),
            T.StructField("data_origin", T.StringType(), False),
            T.StructField("simulation_seed", T.IntegerType(), False),
            T.StructField("scenario", T.StringType(), False),
            T.StructField("warehouse_id", T.StringType(), False),
            T.StructField("location_id", T.StringType(), False),
            T.StructField("hub_name", T.StringType(), True),
            T.StructField("country", T.StringType(), True),
            T.StructField("hub_lat", T.DoubleType(), True),
            T.StructField("hub_lon", T.DoubleType(), True),
            T.StructField("sku_id", T.StringType(), False),
            T.StructField("on_hand_qty", T.IntegerType(), False),
            T.StructField("reserved_qty", T.IntegerType(), False),
            T.StructField("available_qty", T.IntegerType(), False),
            T.StructField("reorder_point", T.IntegerType(), False),
            T.StructField("safety_stock", T.IntegerType(), False),
            T.StructField("avg_daily_demand", T.DoubleType(), False),
            T.StructField("days_of_supply", T.DoubleType(), False),
            T.StructField("snapshot_ts", T.StringType(), False),
            T.StructField("ingested_at", T.StringType(), False),
            T.StructField("event_date", T.StringType(), False),
            T.StructField("batch_id", T.StringType(), False),
        ]
    ),
    "supplier_events": T.StructType(
        [
            T.StructField("event_id", T.StringType(), False),
            T.StructField("schema_version", T.StringType(), False),
            T.StructField("data_origin", T.StringType(), False),
            T.StructField("simulation_seed", T.IntegerType(), False),
            T.StructField("scenario", T.StringType(), False),
            T.StructField("supplier_id", T.StringType(), False),
            T.StructField("location_id", T.StringType(), False),
            T.StructField("hub_name", T.StringType(), True),
            T.StructField("country", T.StringType(), True),
            T.StructField("hub_lat", T.DoubleType(), True),
            T.StructField("hub_lon", T.DoubleType(), True),
            T.StructField("specialty", T.StringType(), False),
            T.StructField("event_type", T.StringType(), False),
            T.StructField("capacity_pct", T.DoubleType(), False),
            T.StructField("expected_delay_hours", T.IntegerType(), False),
            T.StructField("status", T.StringType(), False),
            T.StructField("event_ts", T.StringType(), False),
            T.StructField("ingested_at", T.StringType(), False),
            T.StructField("event_date", T.StringType(), False),
            T.StructField("batch_id", T.StringType(), False),
        ]
    ),
    "warehouse_events": T.StructType(
        [
            T.StructField("event_id", T.StringType(), False),
            T.StructField("schema_version", T.StringType(), False),
            T.StructField("data_origin", T.StringType(), False),
            T.StructField("simulation_seed", T.IntegerType(), False),
            T.StructField("scenario", T.StringType(), False),
            T.StructField("warehouse_id", T.StringType(), False),
            T.StructField("location_id", T.StringType(), False),
            T.StructField("hub_name", T.StringType(), True),
            T.StructField("country", T.StringType(), True),
            T.StructField("hub_lat", T.DoubleType(), True),
            T.StructField("hub_lon", T.DoubleType(), True),
            T.StructField("event_type", T.StringType(), False),
            T.StructField("throughput_pct", T.DoubleType(), False),
            T.StructField("dock_utilization_pct", T.DoubleType(), False),
            T.StructField("status", T.StringType(), False),
            T.StructField("event_ts", T.StringType(), False),
            T.StructField("ingested_at", T.StringType(), False),
            T.StructField("event_date", T.StringType(), False),
            T.StructField("batch_id", T.StringType(), False),
        ]
    ),
}

DLQ_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType(), False),
        T.StructField("schema_version", T.StringType(), False),
        T.StructField("source_topic", T.StringType(), False),
        T.StructField("kafka_partition", T.IntegerType(), True),
        T.StructField("kafka_offset", T.LongType(), True),
        T.StructField("data_origin", T.StringType(), False),
        T.StructField("error_type", T.StringType(), False),
        T.StructField("error_message", T.StringType(), False),
        T.StructField("raw_payload", T.StringType(), False),
        T.StructField("failed_at", T.StringType(), False),
    ]
)


def build_spark_session(storage: StorageConfig, app_name: str = "SupplyPulseBronzeSilver") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "1g"))
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.extraJavaOptions", "-Dio.netty.tryReflectionSetAccessible=true")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    )
    for k, v in storage.spark_hadoop_conf().items():
        builder = builder.config(k, v)
    return builder.getOrCreate()


def _merge_parquet_atomic(
    spark: SparkSession,
    storage: StorageConfig,
    layer: str,
    dataset: str,
    new_df: DataFrame,
    pk_cols: list[str],
    order_col: str,
    partition_col: str,
    keep_earliest: bool = False,
) -> int:
    """Idempotently merge new_df with existing Parquet dataset using deterministic dedupe."""
    target_uri = storage.dataset_uri(layer, dataset)

    if storage.backend == "local":
        target_path = storage.local_dataset_path(layer, dataset)
        has_existing = target_path.exists() and any(target_path.rglob("*.parquet"))
        if has_existing:
            existing_df = spark.read.schema(new_df.schema).parquet(target_uri)
            combined = existing_df.unionByName(new_df)
        else:
            combined = new_df

        order_expr = F.col(order_col).asc() if keep_earliest else F.col(order_col).desc()
        win = Window.partitionBy(*[F.col(c) for c in pk_cols]).orderBy(order_expr)
        deduped = combined.withColumn("_rn", F.row_number().over(win)).filter(F.col("_rn") == 1).drop("_rn")

        # Write to sibling staging directory first, then swap atomically (no self-read corruption).
        target_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = target_path.parent / f".tmp_{dataset.replace('/', '_')}_{uuid.uuid4().hex[:8]}"
        bak_path = target_path.parent / f".bak_{dataset.replace('/', '_')}_{uuid.uuid4().hex[:8]}"
        try:
            deduped.write.mode("overwrite").partitionBy(partition_col).parquet(tmp_path.as_uri())
            if target_path.exists():
                target_path.rename(bak_path)
            tmp_path.rename(target_path)
            if bak_path.exists():
                shutil.rmtree(bak_path)
        except Exception:
            if not target_path.exists() and bak_path.exists():
                bak_path.rename(target_path)
            if tmp_path.exists():
                shutil.rmtree(tmp_path)
            raise

        return spark.read.parquet(target_uri).count()

    # Cloud object-storage mode (MinIO / AWS S3 in Phase 8)
    new_df.dropDuplicates(pk_cols).write.mode("append").partitionBy(partition_col).parquet(target_uri)
    return new_df.dropDuplicates(pk_cols).count()


def _upsert_bronze_postgres(conn: Any, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    values = [
        (
            r["source_topic"],
            r["kafka_partition"],
            r["kafka_offset"],
            r["event_id"],
            r["kafka_key"],
            r["kafka_ts"],
            r["ingested_at"],
            r["data_origin"],
            r["schema_version"],
            r["is_valid"],
            r["raw_text"],
            r["raw_payload_json"],
            r["batch_id"],
            r["ingest_date"],
        )
        for r in rows
    ]
    sql = """
        INSERT INTO bronze.raw_events (
            source_topic, kafka_partition, kafka_offset, event_id, kafka_key,
            kafka_ts, ingested_at, data_origin, schema_version, is_valid,
            raw_text, raw_payload, batch_id, ingest_date
        ) VALUES %s
        ON CONFLICT (source_topic, kafka_partition, kafka_offset) DO NOTHING
    """
    with conn.cursor() as cur:
        execute_values(cur, sql, values, page_size=200)


def _upsert_silver_postgres(conn: Any, table_name: str, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    # Deduplicate by event_id within the same micro-batch (latest wins) so Postgres
    # ON CONFLICT DO UPDATE never raises CardinalityViolation on repeated API polls.
    deduped = {r["event_id"]: r for r in sorted(rows, key=lambda x: x["ingested_at"])}
    rows = list(deduped.values())
    cols = list(rows[0].keys())
    col_list = ", ".join(cols)
    update_cols = ", ".join(f"{c} = EXCLUDED.{c}" for c in cols if c != "event_id")
    values = [tuple(r[c] for c in cols) for r in rows]
    sql = f"""
        INSERT INTO silver.{table_name} ({col_list})
        VALUES %s
        ON CONFLICT (event_id) DO UPDATE SET
            {update_cols}
        WHERE EXCLUDED.ingested_at >= silver.{table_name}.ingested_at
    """
    with conn.cursor() as cur:
        execute_values(cur, sql, values, page_size=200)


def _insert_dlq_postgres(conn: Any, dlq_rows: list[dict[str, Any]]) -> int:
    if not dlq_rows:
        return 0
    inserted = 0
    sql = """
        INSERT INTO ops.dlq_records (
            source_topic, kafka_partition, kafka_offset, data_origin,
            error_type, error_message, raw_payload, failed_at
        )
        SELECT %s, %s, %s, %s, %s, %s, %s, %s
        WHERE NOT EXISTS (
            SELECT 1 FROM ops.dlq_records
            WHERE source_topic = %s AND kafka_partition = %s AND kafka_offset = %s
        )
    """
    with conn.cursor() as cur:
        for r in dlq_rows:
            cur.execute(
                sql,
                (
                    r["source_topic"],
                    r["kafka_partition"],
                    r["kafka_offset"],
                    r["data_origin"],
                    r["error_type"],
                    r["error_message"],
                    r["raw_payload"],
                    r["failed_at"],
                    r["source_topic"],
                    r["kafka_partition"],
                    r["kafka_offset"],
                ),
            )
            inserted += cur.rowcount
    return inserted


def _log_pipeline_run(
    conn: Any,
    *,
    run_id: str,
    status: str,
    started_at: str,
    ended_at: str | None,
    rows_read: int,
    rows_written: int,
    rows_dlq: int,
    dq_passed: bool | None,
    notes: str,
) -> None:
    sql = """
        INSERT INTO ops.pipeline_runs (
            run_id, dag_id, task_id, layer, started_at, ended_at,
            status, rows_read, rows_written, rows_dlq, dq_passed, notes
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (run_id) DO UPDATE SET
            ended_at = EXCLUDED.ended_at,
            status = EXCLUDED.status,
            rows_read = EXCLUDED.rows_read,
            rows_written = EXCLUDED.rows_written,
            rows_dlq = EXCLUDED.rows_dlq,
            dq_passed = EXCLUDED.dq_passed,
            notes = EXCLUDED.notes
    """
    with conn.cursor() as cur:
        cur.execute(
            sql,
            (
                run_id,
                "manual_phase3",
                "bronze_silver_pipeline",
                "bronze_silver",
                started_at,
                ended_at,
                status,
                rows_read,
                rows_written,
                rows_dlq,
                dq_passed,
                notes,
            ),
        )


def _pg_dsn() -> str:
    host = os.environ.get("POSTGRES_HOST", "postgres")
    port = os.environ.get("POSTGRES_PORT", "5432")
    db = os.environ.get("POSTGRES_DB", "supplypulse")
    user = os.environ.get("POSTGRES_USER", "supplypulse")
    password = os.environ.get("POSTGRES_PASSWORD", "change_me_local_dev_only")
    return f"host={host} port={port} dbname={db} user={user} password={password}"


def process_dataframe(
    *,
    spark: SparkSession,
    kafka_df: DataFrame,
    storage: StorageConfig,
    bootstrap_servers: str,
    batch_id: str,
    mode: str,
    publish_dlq: bool,
    fail_before_silver: bool,
    logger: Any,
) -> tuple[int, int, int]:
    """Process one Kafka batch (from stream foreachBatch or replay read) idempotently."""
    raw_records = kafka_df.select("topic", "partition", "offset", "key", "value", "timestamp").collect()
    if not raw_records:
        logger.info("Batch %s: 0 new Kafka records to process.", batch_id)
        return 0, 0, 0

    hubs = load_hubs()
    registry = SchemaRegistry()
    ingested_at_iso = to_utc_iso(utc_now())

    bronze_rows: list[dict[str, Any]] = []
    silver_by_table: dict[str, list[dict[str, Any]]] = {t: [] for t in TOPIC_TO_SILVER_TABLE.values()}
    dlq_rows: list[dict[str, Any]] = []

    for rec in raw_records:
        kafka_ts_iso = (
            to_utc_iso(rec["timestamp"].replace(tzinfo=timezone.utc))
            if rec["timestamp"] is not None
            else None
        )
        key_str = None if rec["key"] is None else rec["key"].decode("utf-8", errors="replace")
        bronze_row, silver_row, dlq_row = classify_kafka_record(
            topic=rec["topic"],
            partition=rec["partition"],
            offset=rec["offset"],
            key=key_str,
            raw_bytes=bytes(rec["value"]) if rec["value"] is not None else None,
            kafka_ts_iso=kafka_ts_iso,
            ingested_at_iso=ingested_at_iso,
            batch_id=batch_id,
            hubs=hubs,
            registry=registry,
        )
        bronze_rows.append(bronze_row)
        if silver_row is not None:
            silver_by_table[TOPIC_TO_SILVER_TABLE[rec["topic"]]].append(silver_row)
        if dlq_row is not None:
            registry.validate("dlq.events", dlq_row)
            dlq_rows.append(dlq_row)

    # 1. Write Bronze Parquet (atomic dedupe by topic+partition+offset)
    bronze_df = spark.createDataFrame(bronze_rows, schema=BRONZE_SCHEMA)
    bronze_parquet_total = _merge_parquet_atomic(
        spark,
        storage,
        layer="bronze",
        dataset="raw_events",
        new_df=bronze_df,
        pk_cols=["source_topic", "kafka_partition", "kafka_offset"],
        order_col="ingested_at",
        partition_col="ingest_date",
        keep_earliest=True,
    )

    # Fault-injection hook used to verify Spark checkpoint does NOT advance on mid-run crash
    if fail_before_silver:
        raise RuntimeError("Simulated mid-batch failure before Silver commit (--fail-before-silver).")

    # 2. Write Silver Parquet per dataset (atomic dedupe by event_id)
    silver_written_batch = 0
    for table_name, rows in silver_by_table.items():
        if not rows:
            continue
        sdf = spark.createDataFrame(rows, schema=SILVER_SCHEMAS[table_name])
        _merge_parquet_atomic(
            spark,
            storage,
            layer="silver",
            dataset=table_name,
            new_df=sdf,
            pk_cols=["event_id"],
            order_col="ingested_at",
            partition_col="event_date",
            keep_earliest=False,
        )
        silver_written_batch += len(rows)

    # 3. Write DLQ Parquet audit copy if any invalid events
    if dlq_rows:
        ddf = spark.createDataFrame(dlq_rows, schema=DLQ_SCHEMA).withColumn(
            "failed_date", F.substring(F.col("failed_at"), 1, 10)
        )
        _merge_parquet_atomic(
            spark,
            storage,
            layer="bronze",
            dataset="dlq_events",
            new_df=ddf,
            pk_cols=["source_topic", "kafka_partition", "kafka_offset"],
            order_col="failed_at",
            partition_col="failed_date",
            keep_earliest=True,
        )

    # 4. Idempotent PostgreSQL transaction for Bronze + Silver + ops.dlq_records
    with psycopg2.connect(_pg_dsn()) as conn:
        _upsert_bronze_postgres(conn, bronze_rows)
        for table_name, rows in silver_by_table.items():
            _upsert_silver_postgres(conn, table_name, rows)
        _insert_dlq_postgres(conn, dlq_rows)
        conn.commit()

    # 5. Publish invalid events to Kafka DLQ topic when enabled
    if dlq_rows and publish_dlq:
        publisher = KafkaEventPublisher(bootstrap_servers, logger)
        for d in dlq_rows:
            publisher.publish_json("dlq.events", d["source_topic"], d)
        delivered, failed = publisher.flush()
        logger.warning("Routed %d malformed record(s) to dlq.events (delivered=%d failed=%d)", len(dlq_rows), delivered, failed)
        if failed > 0:
            raise RuntimeError(f"Failed to deliver {failed} DLQ message(s) to Kafka.")

    logger.info(
        "Batch %s committed [mode=%s]: read=%d bronze_parquet_total=%d silver_valid=%d dlq=%d",
        batch_id,
        mode,
        len(raw_records),
        bronze_parquet_total,
        silver_written_batch,
        len(dlq_rows),
    )
    return len(raw_records), silver_written_batch, len(dlq_rows)


def main() -> int:
    parser = argparse.ArgumentParser(description="SupplyPulse PySpark Bronze/Silver/DLQ pipeline")
    parser.add_argument("--mode", choices=["stream", "replay"], default="stream")
    parser.add_argument("--bootstrap-servers", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--checkpoint-name", default="bronze_silver_stream")
    parser.add_argument("--publish-dlq-on-replay", action="store_true")
    parser.add_argument(
        "--fail-before-silver",
        action="store_true",
        help="Fault-injection test flag: fail after Bronze write to prove checkpoint recovery.",
    )
    args = parser.parse_args()

    logger = setup_logger("bronze_silver_pipeline")
    storage = StorageConfig.from_env()
    run_id = f"bs-{args.mode}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"
    started_at_iso = to_utc_iso(utc_now())
    t0 = time.monotonic()

    totals = {"read": 0, "silver": 0, "dlq": 0}
    spark = build_spark_session(storage)
    spark.sparkContext.setLogLevel("WARN")
    topics_csv = ",".join(SOURCE_TOPICS)
    publish_dlq = (args.mode == "stream") or args.publish_dlq_on_replay

    with psycopg2.connect(_pg_dsn()) as conn:
        _log_pipeline_run(
            conn,
            run_id=run_id,
            status="running",
            started_at=started_at_iso,
            ended_at=None,
            rows_read=0,
            rows_written=0,
            rows_dlq=0,
            dq_passed=None,
            notes=f"mode={args.mode} backend={storage.backend}",
        )
        conn.commit()

    try:
        if args.mode == "stream":
            checkpoint_uri = storage.checkpoint_uri(args.checkpoint_name)
            stream_df = (
                spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", args.bootstrap_servers)
                .option("subscribe", topics_csv)
                .option("startingOffsets", "earliest")
                .option("failOnDataLoss", "false")
                .load()
            )

            def handle_batch(batch_df: DataFrame, epoch_id: int) -> None:
                r, s, d = process_dataframe(
                    spark=spark,
                    kafka_df=batch_df,
                    storage=storage,
                    bootstrap_servers=args.bootstrap_servers,
                    batch_id=f"{run_id}-ep{epoch_id}",
                    mode="stream",
                    publish_dlq=publish_dlq,
                    fail_before_silver=args.fail_before_silver,
                    logger=logger,
                )
                totals["read"] += r
                totals["silver"] += s
                totals["dlq"] += d

            query = (
                stream_df.writeStream.foreachBatch(handle_batch)
                .option("checkpointLocation", checkpoint_uri)
                .trigger(availableNow=True)
                .start()
            )
            query.awaitTermination()
        else:
            replay_df = (
                spark.read.format("kafka")
                .option("kafka.bootstrap.servers", args.bootstrap_servers)
                .option("subscribe", topics_csv)
                .option("startingOffsets", "earliest")
                .option("endingOffsets", "latest")
                .load()
            )
            r, s, d = process_dataframe(
                spark=spark,
                kafka_df=replay_df,
                storage=storage,
                bootstrap_servers=args.bootstrap_servers,
                batch_id=run_id,
                mode="replay",
                publish_dlq=publish_dlq,
                fail_before_silver=args.fail_before_silver,
                logger=logger,
            )
            totals["read"] += r
            totals["silver"] += s
            totals["dlq"] += d

        elapsed_s = round(time.monotonic() - t0, 2)
        peak_rss_mb = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 1)
        notes = (
            f"mode={args.mode} backend={storage.backend} "
            f"elapsed_s={elapsed_s} python_peak_rss_mb={peak_rss_mb}"
        )
        with psycopg2.connect(_pg_dsn()) as conn:
            _log_pipeline_run(
                conn,
                run_id=run_id,
                status="success",
                started_at=started_at_iso,
                ended_at=to_utc_iso(utc_now()),
                rows_read=totals["read"],
                rows_written=totals["silver"],
                rows_dlq=totals["dlq"],
                dq_passed=(totals["dlq"] == 0),
                notes=notes,
            )
            conn.commit()
        logger.info("Run %s SUCCESS | %s | totals=%s", run_id, notes, totals)
        return 0
    except Exception as exc:
        elapsed_s = round(time.monotonic() - t0, 2)
        with psycopg2.connect(_pg_dsn()) as conn:
            _log_pipeline_run(
                conn,
                run_id=run_id,
                status="failed",
                started_at=started_at_iso,
                ended_at=to_utc_iso(utc_now()),
                rows_read=totals["read"],
                rows_written=totals["silver"],
                rows_dlq=totals["dlq"],
                dq_passed=False,
                notes=f"mode={args.mode} elapsed_s={elapsed_s} error={type(exc).__name__}: {str(exc)[:300]}",
            )
            conn.commit()
        logger.error("Run %s FAILED after %.2fs: %s", run_id, elapsed_s, exc)
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
