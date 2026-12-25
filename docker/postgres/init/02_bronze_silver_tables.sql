-- SupplyPulse — Phase 3 Bronze & Silver Tables
-- Idempotent DDL (safe to re-run against an existing PostgreSQL database).
-- Strictly NO Gold tables or risk scoring here (reserved for Phase 5 dbt).

-- ===================== BRONZE LAYER (Immutable Raw Mirror) =====================
CREATE TABLE IF NOT EXISTS bronze.raw_events (
    source_topic    TEXT NOT NULL,
    kafka_partition INT NOT NULL,
    kafka_offset    BIGINT NOT NULL,
    event_id        TEXT,
    kafka_key       TEXT,
    kafka_ts        TIMESTAMPTZ,
    ingested_at     TIMESTAMPTZ NOT NULL,
    data_origin     TEXT NOT NULL,
    schema_version  TEXT,
    is_valid        BOOLEAN NOT NULL,
    raw_text        TEXT NOT NULL,
    raw_payload     JSONB,
    batch_id        TEXT NOT NULL,
    ingest_date     DATE NOT NULL,
    PRIMARY KEY (source_topic, kafka_partition, kafka_offset)
);

CREATE INDEX IF NOT EXISTS idx_bronze_raw_events_origin_date
    ON bronze.raw_events (data_origin, ingest_date);

-- ===================== SILVER LAYER (Cleaned, Typed, Deduplicated, Enriched) =====================
CREATE TABLE IF NOT EXISTS silver.weather_observations (
    event_id              TEXT PRIMARY KEY,
    schema_version        TEXT NOT NULL,
    data_origin           TEXT NOT NULL CHECK (data_origin = 'real'),
    source_provider       TEXT NOT NULL,
    location_id           TEXT NOT NULL,
    hub_name              TEXT NOT NULL,
    country               TEXT NOT NULL,
    lat                   DOUBLE PRECISION NOT NULL,
    lon                   DOUBLE PRECISION NOT NULL,
    observed_at           TIMESTAMPTZ NOT NULL,
    ingested_at           TIMESTAMPTZ NOT NULL,
    temp_c                DOUBLE PRECISION,
    relative_humidity_pct DOUBLE PRECISION,
    wind_speed_kmh        DOUBLE PRECISION,
    wind_gust_kmh         DOUBLE PRECISION,
    precip_mm             DOUBLE PRECISION,
    pressure_msl_hpa      DOUBLE PRECISION,
    weather_code          INT,
    severity_hint         TEXT NOT NULL,
    event_date            DATE NOT NULL,
    batch_id              TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS silver.weather_alerts (
    event_id        TEXT PRIMARY KEY,
    alert_id        TEXT NOT NULL,
    schema_version  TEXT NOT NULL,
    data_origin     TEXT NOT NULL CHECK (data_origin = 'real_derived'),
    source_provider TEXT NOT NULL,
    location_id     TEXT NOT NULL,
    hub_name        TEXT,
    country         TEXT,
    hub_lat         DOUBLE PRECISION,
    hub_lon         DOUBLE PRECISION,
    event_type      TEXT NOT NULL,
    severity        TEXT NOT NULL,
    headline        TEXT NOT NULL,
    trigger_metric  TEXT NOT NULL,
    trigger_value   DOUBLE PRECISION NOT NULL,
    threshold_value DOUBLE PRECISION NOT NULL,
    effective_at    TIMESTAMPTZ NOT NULL,
    expires_at      TIMESTAMPTZ NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL,
    event_date      DATE NOT NULL,
    batch_id        TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS silver.shipment_events (
    event_id                TEXT PRIMARY KEY,
    schema_version          TEXT NOT NULL,
    data_origin             TEXT NOT NULL CHECK (data_origin = 'simulated'),
    simulation_seed         INT NOT NULL,
    scenario                TEXT NOT NULL,
    shipment_id             TEXT NOT NULL,
    route_id                TEXT NOT NULL,
    origin_location_id      TEXT NOT NULL,
    dest_location_id        TEXT NOT NULL,
    supplier_id             TEXT NOT NULL,
    warehouse_id            TEXT NOT NULL,
    sku_id                  TEXT NOT NULL,
    quantity                INT NOT NULL,
    event_type              TEXT NOT NULL,
    carrier                 TEXT NOT NULL,
    planned_eta_ts          TIMESTAMPTZ NOT NULL,
    estimated_eta_ts        TIMESTAMPTZ NOT NULL,
    delay_minutes           INT NOT NULL,
    current_lat             DOUBLE PRECISION NOT NULL,
    current_lon             DOUBLE PRECISION NOT NULL,
    nearest_location_id     TEXT NOT NULL,
    nearest_hub_name        TEXT NOT NULL,
    nearest_hub_distance_km DOUBLE PRECISION NOT NULL,
    event_ts                TIMESTAMPTZ NOT NULL,
    ingested_at             TIMESTAMPTZ NOT NULL,
    event_date              DATE NOT NULL,
    batch_id                TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS silver.inventory_snapshots (
    event_id         TEXT PRIMARY KEY,
    schema_version   TEXT NOT NULL,
    data_origin      TEXT NOT NULL CHECK (data_origin = 'simulated'),
    simulation_seed  INT NOT NULL,
    scenario         TEXT NOT NULL,
    warehouse_id     TEXT NOT NULL,
    location_id      TEXT NOT NULL,
    hub_name         TEXT,
    country          TEXT,
    hub_lat          DOUBLE PRECISION,
    hub_lon          DOUBLE PRECISION,
    sku_id           TEXT NOT NULL,
    on_hand_qty      INT NOT NULL,
    reserved_qty     INT NOT NULL,
    available_qty    INT NOT NULL,
    reorder_point    INT NOT NULL,
    safety_stock     INT NOT NULL,
    avg_daily_demand DOUBLE PRECISION NOT NULL,
    days_of_supply   DOUBLE PRECISION NOT NULL,
    snapshot_ts      TIMESTAMPTZ NOT NULL,
    ingested_at      TIMESTAMPTZ NOT NULL,
    event_date       DATE NOT NULL,
    batch_id         TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS silver.supplier_events (
    event_id             TEXT PRIMARY KEY,
    schema_version       TEXT NOT NULL,
    data_origin          TEXT NOT NULL CHECK (data_origin = 'simulated'),
    simulation_seed      INT NOT NULL,
    scenario             TEXT NOT NULL,
    supplier_id          TEXT NOT NULL,
    location_id          TEXT NOT NULL,
    hub_name             TEXT,
    country              TEXT,
    hub_lat              DOUBLE PRECISION,
    hub_lon              DOUBLE PRECISION,
    specialty            TEXT NOT NULL,
    event_type           TEXT NOT NULL,
    capacity_pct         DOUBLE PRECISION NOT NULL,
    expected_delay_hours INT NOT NULL,
    status               TEXT NOT NULL,
    event_ts             TIMESTAMPTZ NOT NULL,
    ingested_at          TIMESTAMPTZ NOT NULL,
    event_date           DATE NOT NULL,
    batch_id             TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS silver.warehouse_events (
    event_id             TEXT PRIMARY KEY,
    schema_version       TEXT NOT NULL,
    data_origin          TEXT NOT NULL CHECK (data_origin = 'simulated'),
    simulation_seed      INT NOT NULL,
    scenario             TEXT NOT NULL,
    warehouse_id         TEXT NOT NULL,
    location_id          TEXT NOT NULL,
    hub_name             TEXT,
    country              TEXT,
    hub_lat              DOUBLE PRECISION,
    hub_lon              DOUBLE PRECISION,
    event_type           TEXT NOT NULL,
    throughput_pct       DOUBLE PRECISION NOT NULL,
    dock_utilization_pct DOUBLE PRECISION NOT NULL,
    status               TEXT NOT NULL,
    event_ts             TIMESTAMPTZ NOT NULL,
    ingested_at          TIMESTAMPTZ NOT NULL,
    event_date           DATE NOT NULL,
    batch_id             TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_silver_shipments_nearest_hub
    ON silver.shipment_events (nearest_location_id, event_date);
CREATE INDEX IF NOT EXISTS idx_silver_inventory_wh_sku
    ON silver.inventory_snapshots (warehouse_id, sku_id, snapshot_ts DESC);
CREATE INDEX IF NOT EXISTS idx_silver_weather_loc_obs
    ON silver.weather_observations (location_id, observed_at DESC);
