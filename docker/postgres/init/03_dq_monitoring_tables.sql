-- SupplyPulse — Phase 4 Data Quality Monitoring Tables
-- Idempotent DDL for storing Great Expectations & temporal/integrity validation history.

CREATE TABLE IF NOT EXISTS ops.dq_runs (
    dq_run_id       TEXT PRIMARY KEY,
    bronze_schema   TEXT NOT NULL,
    silver_schema   TEXT NOT NULL,
    started_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ended_at        TIMESTAMPTZ,
    overall_status  TEXT NOT NULL CHECK (overall_status IN ('passed', 'passed_with_warnings', 'failed')),
    total_checks    INT NOT NULL DEFAULT 0,
    passed_checks   INT NOT NULL DEFAULT 0,
    blocking_failed INT NOT NULL DEFAULT 0,
    warnings_failed INT NOT NULL DEFAULT 0,
    data_docs_path  TEXT,
    notes           TEXT
);

CREATE TABLE IF NOT EXISTS ops.dq_validation_results (
    result_id        BIGSERIAL PRIMARY KEY,
    dq_run_id        TEXT NOT NULL REFERENCES ops.dq_runs(dq_run_id) ON DELETE CASCADE,
    suite_name       TEXT NOT NULL,
    layer            TEXT NOT NULL CHECK (layer IN ('bronze', 'silver')),
    table_name       TEXT NOT NULL,
    check_engine     TEXT NOT NULL CHECK (check_engine IN ('great_expectations', 'sql_invariant')),
    expectation_type TEXT NOT NULL,
    column_name      TEXT,
    severity         TEXT NOT NULL CHECK (severity IN ('blocking', 'warning')),
    success          BOOLEAN NOT NULL,
    observed_value   TEXT,
    unexpected_count BIGINT,
    details          TEXT,
    checked_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_ops_dq_runs_started
    ON ops.dq_runs (started_at DESC);

CREATE INDEX IF NOT EXISTS idx_ops_dq_results_run_severity
    ON ops.dq_validation_results (dq_run_id, severity, success);
