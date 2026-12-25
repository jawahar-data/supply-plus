-- SupplyPulse — Phase 1 PostgreSQL Initialization
-- Runs ONCE when the `supplypulse_pg_data` named volume is created empty.
-- Isolates Medallion layers, operational metadata, and future Airflow metadata
-- inside a single lightweight PostgreSQL 16 instance.

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS ops;
CREATE SCHEMA IF NOT EXISTS airflow_meta;

COMMENT ON SCHEMA bronze IS 'Raw, append-only landed events (real Open-Meteo weather + simulated ops).';
COMMENT ON SCHEMA silver IS 'Cleaned, deduplicated, typed, and geo-linked records (PySpark + GX validated).';
COMMENT ON SCHEMA gold IS 'Analytics-ready star schema, risk marts, and disruption alerts (dbt).';
COMMENT ON SCHEMA ops IS 'Pipeline execution audit logs, freshness tracking, and DLQ inspection tables.';
COMMENT ON SCHEMA airflow_meta IS 'Isolated metadata schema reserved for Apache Airflow 2.10.x (Phase 6).';

-- Lightweight operational run log (populated starting in Phases 3-6)
CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    run_id          TEXT PRIMARY KEY,
    dag_id          TEXT,
    task_id         TEXT,
    layer           TEXT NOT NULL,
    started_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ended_at        TIMESTAMPTZ,
    status          TEXT NOT NULL CHECK (status IN ('running', 'success', 'failed', 'skipped')),
    rows_read       BIGINT NOT NULL DEFAULT 0,
    rows_written    BIGINT NOT NULL DEFAULT 0,
    rows_dlq        BIGINT NOT NULL DEFAULT 0,
    dq_passed       BOOLEAN,
    notes           TEXT
);

-- Dead-letter queue mirror for SQL inspection and health dashboards (populated starting in Phase 3)
CREATE TABLE IF NOT EXISTS ops.dlq_records (
    dlq_id          BIGSERIAL PRIMARY KEY,
    source_topic    TEXT NOT NULL,
    kafka_partition INT,
    kafka_offset    BIGINT,
    data_origin     TEXT,
    error_type      TEXT NOT NULL,
    error_message   TEXT,
    raw_payload     TEXT NOT NULL,
    failed_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_ops_pipeline_runs_started_at
    ON ops.pipeline_runs (started_at DESC);

CREATE INDEX IF NOT EXISTS idx_ops_dlq_records_source_failed
    ON ops.dlq_records (source_topic, failed_at DESC);
