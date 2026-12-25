# Phase 3 Runbook — Bronze & Silver Data Layer (PySpark `local[2]`)

## 1. Architecture & Compatibility

- **Runtime:** Lightweight profiled Docker image `supplypulse/spark-job:3.5.5` (`python:3.12-slim-bookworm` + `openjdk-17-jre-headless` + `pyspark==3.5.5` + pre-cached `spark-sql-kafka-0-10_2.12:3.5.5` and 10 transitive JARs). No Java install needed on the Ubuntu host.
- **Laptop Resource Caps:** `master("local[2]")`, `spark.driver.memory=1g`, `spark.sql.shuffle.partitions=4`, `spark.ui.enabled=false`, `mem_limit: 1536m`, `cpus: "2.0"`, **0 MB idle** (`profiles: ["spark"]`).
- **Storage Abstraction (`processing/storage.py`):** Reads `STORAGE_BACKEND=local | minio | s3`. Currently writes local Parquet under `data/bronze/` and `data/silver/`; switching to AWS S3 in Phase 8 requires configuration only.
- **Single Source of Truth Contracts:** Reuses Phase 2 Draft 2020-12 JSON Schemas (`config/schemas/*.v1.json`) for Silver validation & DLQ routing.
- **Geospatial Enrichment (`processing/geo.py`):** Computes Haversine distance from each shipment's `current_lat/current_lon` to the nearest of the 10 India/APAC hubs (`nearest_location_id`, `nearest_hub_name`, `nearest_hub_distance_km`), and enriches inventory/supplier/warehouse/alert events with hub metadata.

## 2. Actual Phase 3 Test Results (`2026-12-24`)

### Unit Tests & Pre-Implementation Check
- **Phase 2 + Phase 3 unit tests (`pytest`):** **`13 passed in 1.81s`** (`tests/unit/`).
- **Upgraded Phase 2 count check (`scripts/validate_phase2.py`):** `[PASS]` with exact minimum counts derived from `hubs.json` & `master_seed.json` (`weather.observations=10/10`, `shipments.events=24/24`, `inventory.snapshots=36/36`, `suppliers.events=6/6`, `warehouse.events=4/4`, `0` invalid).

### Live PySpark Execution & Recovery Matrix (`ops.pipeline_runs`)

| Test Run | Mode | Rows Read | Silver Written | DLQ | Wall Time | Python Peak RSS | Outcome |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| 1. Initial ingest (`port_storm` + real weather) | `stream` | `80` | `80` | `0` | `26.36s` | `50.6 MB` | `success` |
| 2. Full replay idempotency check | `replay` | `80` | `80` | `0` | `27.16s` | `49.7 MB` | `success` (`0` dupes) |
| 3. Fault-injection test (`--fail-before-silver`) | `stream` | `0` committed | `0` | `0` | `19.71s` | — | `failed` (expected; checkpoint held) |
| 4. Recovery + malformed DLQ routing (`supplier_halt` + 3 bad) | `stream` | `61` | `58` | `3` | `26.77s` | `62.8 MB` | `success` (`delivered=3 failed=0` to `dlq.events`) |

### Active Container Resource Snapshot (During Spark Execution)
Captured via `docker stats --no-stream` while `local[2]` Spark was actively processing Test 4:

| Container | CPU % | Memory Usage / Limit | Mem % |
| --- | --- | --- | --- |
| `supplypulse-spark-job` (active) | `199.75%` | `475.4 MiB / 1.5 GiB` | `30.95%` |
| `supplypulse-kafka` | `2.19%` | `339.6 MiB / 1.25 GiB` | `26.53%` |
| `supplypulse-postgres` | `0.02%` | `36.42 MiB / 768 MiB` | `4.74%` |

*(Combined active total during PySpark execution: ~`851.4 MiB`. Spark container exits after completion → `0 MiB` idle.)*

### Parquet ↔ PostgreSQL Consistency Audit (`scripts/verify_phase3_consistency.py`)

| Layer / Table | PostgreSQL | Parquet | Duplicates |
| --- | ---: | ---: | ---: |
| `bronze.raw_events` | `141` | `141` | `0` |
| `silver.weather_observations` (`real`) | `10` | `10` | `0` |
| `silver.weather_alerts` (`real_derived`) | `0` | `0` | `0` |
| `silver.shipment_events` (`simulated`) | `36` | `36` | `0` |
| `silver.inventory_snapshots` (`simulated`) | `72` | `72` | `0` |
| `silver.supplier_events` (`simulated`) | `12` | `12` | `0` |
| `silver.warehouse_events` (`simulated`) | `8` | `8` | `0` |

- **DLQ consistency:** PostgreSQL `ops.dlq_records` = `3`, Parquet `data/bronze/_dlq_events` = `3`, Kafka `dlq.events` = `3`.
- **Geo enrichment:** `36 / 36` Silver shipments enriched with `nearest_location_id` & `nearest_hub_distance_km` (`min=0.0 km`, `max=2365.21 km`).
- **Minor cleanup note spotted:** Spark logs a benign warning on `data/bronze/_dlq_events` because of the leading underscore when reading via directory glob; renaming to `dlq_events` is a clean optional polish for Phase 4 (Great Expectations).

## 3. Useful Commands (Inside `~/projects/supplypulse`)

```bash
# Run incremental checkpointed stream batch (availableNow=True)
docker compose --profile core --profile spark run --rm spark-job --mode stream

# Full idempotent replay check (0 duplicates)
docker compose --profile core --profile spark run --rm spark-job --mode replay

# Verify Parquet <-> PostgreSQL consistency & run history
docker compose --profile core --profile spark run --rm \
  -v "$PWD/scripts:/opt/supplypulse/scripts:ro" \
  --entrypoint python spark-job /opt/supplypulse/scripts/verify_phase3_consistency.py
```
