# Phase 4 Runbook — Data Quality Gates (Great Expectations `1.25.0`)

## 1. Architecture & Policy

- **Engine:** Great Expectations Core **`1.25.0`** (installed in WSL2 `~/projects/supplypulse/.venv`, **0 MB idle** — no extra Docker container) + SQL invariant checks for temporal & cross-column rules.
- **Suites (`quality/suites.py`):** 7 separate Bronze & Silver suites (`bronze_raw_events_suite`, `silver_weather_observations_suite`, `silver_weather_alerts_suite`, `silver_shipment_events_suite`, `silver_inventory_snapshots_suite`, `silver_supplier_events_suite`, `silver_warehouse_events_suite`).
- **SQL Invariants (`quality/temporal_checks.py`):** 10 checks covering future-dated timestamps (`> NOW() + 5 min`), Bronze composite PK uniqueness, alert `expires_at >= effective_at`, shipment ETA/delay consistency, and inventory arithmetic (`available_qty = on_hand_qty - reserved_qty`).
- **Severity Separation:**
  - **`blocking`:** missing columns, nulls in PKs/required fields, duplicate `event_id`, bad `data_origin`/enums, invalid ranges/coordinates, broken referential integrity (`hubs.json` & `master_seed.json`), future-dated timestamps, ETA/inventory math errors → exits `1`.
  - **`warning` (non-blocking):** Bronze `is_valid=false` (preserves DLQ payloads verbatim), empty `silver.weather_alerts` (valid during calm real weather), advisory temperature & extreme delay bands → exits `0` (`passed_with_warnings`).
- **Historical Monitoring (`ops` schema):** Every run persists summary + per-check details in `ops.dq_runs` and `ops.dq_validation_results` (`docker/postgres/init/03_dq_monitoring_tables.sql`).
- **Data Docs:** Generated under `quality/great_expectations/gx/uncommitted/data_docs/local_site/index.html` (gitignored).
- **DLQ Polish Completed:** Renamed `data/bronze/_dlq_events` → `data/bronze/dlq_events` and updated both `bronze_silver_pipeline.py` and `verify_phase3_consistency.py`. Re-running `verify_phase3_consistency.py` passed cleanly with **zero underscore-glob warning** (`dlq: postgres=3, parquet=3, kafka_topic=3`).

## 2. Actual Phase 4 Results (`2026-12-24`)

- **Live GX run from WSL2 ext4 (`dq-20261224T112505Z-bd5fc5`):**
  - Wall time: **`~8s`** (`11:25:05Z` → `11:25:13Z`; contrast: `~77s` when run from `/mnt/c/` OneDrive!).
  - Status: **`PASSED_WITH_WARNINGS`** — **`total=207`**, **`passed=205`**, **`blocking_failed=0`**, **`warnings_failed=2`**.
  - Exact non-blocking warnings:
    1. `[WARNING] silver.weather_alerts :: expect_table_row_count_to_be_between` (`observed=0`) — calm real weather at fetch time.
    2. `[WARNING] bronze.raw_events :: expect_column_values_to_be_in_set (col=is_valid)` (`unexpected=3`) — the 3 intentional DLQ malformed records preserved in Bronze.
- **Integration tests (`tests/integration/test_phase4_quality.py`):** **`2 passed in 23.73s`**:
  - Live valid Bronze & Silver pass all blocking expectations.
  - Isolated temporary schema fault injection (`dq_tmp_b_*` / `dq_tmp_s_*`, dropped immediately after) detects duplicate `event_id`, `NULL` `shipment_id`, wrong `data_origin`, invalid `event_type`, broken FK (`SUP-FAKE-99`, `HUB-ZZZ`), negative `quantity`, invalid `lat/lon` (`123.4`, `-250.0`), future-dated `event_ts`, ETA delay mismatch, and broken inventory arithmetic.
- **Phase 2 & 3 regression tests (`tests/unit/`):** **`13 passed in 1.28s`**.
- **Phase 3 consistency check after `dlq_events` rename:** **`[PASS]`** (`bronze=141/141`, `silver=138/138`, `dlq=3/3/3`, `0` duplicates, no Spark underscore warning).

## 3. Honest Limitations & Notes

1. **GX `1.25.0` `DeprecationWarning`:** Passing `schema_name=` to `add_table_asset()` logs deprecation warnings during tests (non-fatal today; future GX major versions expect `search_path` in the datasource connection string).
2. **Empty `weather_alerts` table:** Because real Open-Meteo weather across all 10 hubs was below alert thresholds at fetch time, row-level expectations on `weather_alerts` only trigger once real alerts arrive; schema & empty-table warning are validated immediately.
3. **Run from WSL2 root:** Always run `python -m quality.gx_runner` from `~/projects/supplypulse` so Data Docs generate on fast Linux ext4 rather than `/mnt/c/`.

## 4. Reproducible Commands (Inside `~/projects/supplypulse`)

```bash
# Run Great Expectations + SQL invariants, persist history, rebuild Data Docs
PYTHONPATH=. .venv/bin/python -m quality.gx_runner

# Run Phase 4 integration tests (positive + isolated negative fault injection)
PYTHONPATH=. .venv/bin/python -m pytest -q tests/integration/test_phase4_quality.py

# Re-run Phase 2 & 3 unit regression tests
PYTHONPATH=. .venv/bin/python -m pytest -q tests/unit/

# Open Data Docs in Windows browser from WSL2
explorer.exe "$(wslpath -w quality/great_expectations/gx/uncommitted/data_docs/local_site/index.html)"
```
