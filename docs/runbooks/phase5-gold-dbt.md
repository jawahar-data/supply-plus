# Phase 5 Runbook — Gold Layer & Explainable Disruption Risk Scoring (`dbt-postgres`)

## 1. Pre-Implementation Verification
- **Synthetic `weather_alerts` GX fixture check (`tests/integration/test_weather_alert_fixtures.py`):** **`2 passed in 6.47s`** against isolated temp schemas (`dq_tmp_wb_*`, `dq_tmp_ws_*`). Valid `real_derived` alert passes all blocking checks; invalid alert catches duplicate `event_id`, wrong `data_origin`, unknown hub, invalid severity, and `expires_at < effective_at`. Real `silver.weather_alerts` remains untouched (`0` rows).
- **dbt stack installed in WSL2 `.venv`:** **`dbt-core==1.12.8`** (stable, replaced initial `1.13.0-b1` beta) + **`dbt-postgres==1.11.0`**.
- **Phase 5 hardening completed before Phase 6:**
  - Added `critical_supplier_escalation` (`boolean`), `escalation_reason`, and `operational_priority` to `gold.fact_disruption_risk` while **preserving** the original composite `risk_score` & `risk_category`.
  - Added singular test `assert_critical_supplier_escalation.sql` covering halted Tier-1 suppliers (including `HUB-TYO` under `supplier_halt`).
  - Migrated all generic tests in `schema.yml` to nested `arguments:` syntax — **`0` deprecation warnings**.
  - Re-run results: `dbt build --full-refresh` **`PASS=102 WARN=0 ERROR=0 SKIP=0 TOTAL=102 in 3.79s`**, `dbt docs generate` updated `catalog.json`, `test_phase5_gold_dbt.py` **`3 passed in 10.92s`**.

## 2. Architecture & Schema Layout
- **Seeds (`gold_seeds`):** `seed_hubs` (10 APAC hubs), `seed_suppliers` (6), `seed_products` (9 automotive electronics SKUs), `seed_warehouses` (4).
- **Sources (`silver`):** all 6 GX-validated Silver tables.
- **Staging (`gold_staging`, views):** `stg_weather_observations`, `stg_weather_alerts`, `stg_shipment_events`, `stg_inventory_snapshots`, `stg_supplier_events`, `stg_warehouse_events`.
- **Intermediate (`gold_intermediate`, views):** `int_hub_weather_daily`, `int_hub_shipment_risk`, `int_hub_inventory_risk`, `int_hub_supplier_risk`, `int_hub_warehouse_risk` (latest-record windowing handles late-arriving updates deterministically).
- **Gold Marts (`gold`):**
  - Dimensions (table): `dim_hub`, `dim_supplier`, `dim_product`, `dim_date` (730 rows, 2026–2027).
  - Facts (incremental, `unique_key` + `delete+insert`): `fact_shipments`, `fact_inventory`, `fact_weather` (`is_simulated_outcome = false`), `fact_disruption_risk` (`grain: (hub_key, date_key, scenario)`, `is_simulated_outcome = true`).

## 3. Explainable Risk Score Definition (`0–100`)

$$\text{risk\_score} = \text{clamp}_{[0,100]}\!\big(0.25\,W + 0.25\,D + 0.20\,I + 0.15\,S + 0.15\,H\big)$$

| Component | Weight | Provenance | Meaning & Thresholds |
| --- | ---: | --- | --- |
| `weather_severity_score` ($W$) | `25%` | **Real** / **Real-derived** | Max of alert/hint severity (`minor=25, moderate=55, severe=80, extreme=100`) and continuous wind/precip/heat hazard. Missing weather → `0.00` with explicit `weather_data_status='missing'` flag (never treated as clear!). |
| `shipment_delay_score` ($D$) | `25%` | **Simulated** | `50%` disrupted shipment share (`delayed`/`customs_hold`) + `50%` avg positive delay normalized to 24h (`1440 min = 100`). |
| `inventory_shortage_score` ($I$) | `20%` | **Simulated** | `60%` avg + `40%` max SKU shortage (`days_of_supply`: `<=1.5d→100`, `<=3d→80`, `<=5d→60`, `<=8d→35`, `<=10d→15`, `>10d→0`). |
| `supplier_disruption_score` ($S$) | `15%` | **Simulated** | Capacity drop & status floor (`halted >= 90`, `degraded >= 50`). |
| `warehouse_congestion_score` ($H$) | `15%` | **Simulated** | Throughput loss + dock utilization (`disrupted >= 75`, `congested >= 45`). |

- **Categories:** `LOW` (`0–24.99`), `MODERATE` (`25–49.99`), `HIGH` (`50–74.99`), `CRITICAL` (`75–100`).
- **Provenance safeguard:** Every row in `gold.fact_disruption_risk` carries `is_simulated_outcome = true` and `provenance_summary` (`real_weather+simulated_ops` or `missing_weather+simulated_ops`), enforced by `assert_provenance_flagged.sql`.

## 4. Actual Phase 5 Results (`2026-12-24`)
- **All 4 scenarios ingested through Spark:** `normal` (70 events, `seed=101`) + `warehouse_congestion` (70 events, `seed=202`) processed alongside existing `port_storm` & `supplier_halt` (`ep2`: `read=140`, `bronze_parquet_total=281`, `silver_valid=140`, `dlq=0`, `elapsed_s=32.23s`, `python_peak_rss_mb=51.2`).
- **`dbt build --profiles-dir .`:** **`PASS=98 WARN=0 ERROR=0 SKIP=0 TOTAL=98 in 6.07s`** (4 seeds, 11 views, 4 tables, 4 incremental models, 75 data tests including singular assertions `assert_risk_score_bounds`, `assert_provenance_flagged`, `assert_weather_origin_real`).
- **`dbt docs generate --profiles-dir .`:** `catalog.json` written cleanly under `dbt_supplypulse/target/`.
- **Phase 5 integration tests (`tests/integration/test_phase5_gold_dbt.py`):** **`3 passed in 17.24s`** (all 4 scenarios, weighted formula match, `[0, 100]` bounds, rerun determinism, missing-weather explicit flag, late-arriving incremental event ingestion).

### Sample Actual Gold Disruption Risk Scores (`gold.fact_disruption_risk`)

| Hub | Scenario | Wx | Shp | Inv | Sup | Wh | Final Score | Category | Primary Driver |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| `HUB-MAA` | `port_storm` | `19.32` | `97.00` | `70.66` | `50.00` | `55.88` | **`59.09`** | `HIGH` | `shipment_delay` |
| `HUB-MAA` | `warehouse_congestion` | `19.32` | `1.67` | `55.00` | `1.20` | `75.00` | **`27.68`** | `MODERATE` | `warehouse_congestion` |
| `HUB-MAA` | `normal` | `19.32` | `1.42` | `20.67` | `3.30` | `4.70` | **`10.52`** | `LOW` | `weather_severity` |
| `HUB-BLR` | `port_storm` | `0.00` | `100.00` | `76.00` | `3.80` | `4.80` | **`41.49`** | `MODERATE` | `shipment_delay` |
| `HUB-BLR` | `warehouse_congestion` | `0.00` | `2.91` | `67.00` | `0.00` | `75.00` | **`25.38`** | `MODERATE` | `inventory_shortage` |
| `HUB-BLR` | `normal` | `0.00` | `2.26` | `26.34` | `1.40` | `4.25` | **`6.68`** | `LOW` | `inventory_shortage` |
| `HUB-SIN` | `port_storm` | `0.00` | `100.00` | `21.67` | `50.00` | `70.84` | **`47.46`** | `MODERATE` | `shipment_delay` |
| `HUB-SIN` | `normal` | `0.00` | `1.43` | `7.00` | `0.00` | `5.60` | **`2.60`** | `LOW` | `inventory_shortage` |
| `HUB-TYO` | `supplier_halt` | `14.28` | `0.00` | `0.00` | `98.00` | `0.00` | **`18.27`** | `LOW` | `supplier_disruption` |
| `HUB-TYO` | `normal` | `14.28` | `0.00` | `0.00` | `2.20` | `0.00` | **`3.90`** | `LOW` | `weather_severity` |

## 5. Honest Limitations & Design Notes
1. **Pure-supplier hub dilution:** On `HUB-TYO` during `supplier_halt`, `supplier_disruption_score=98.00`, yet the composite score is only `18.27` (`LOW`) because Tokyo has no local warehouse or inbound shipments (fixed `15%` weight). A future improvement could normalize weights over active components or add a critical-supplier escalation override (`if halted_suppliers > 0 then max(category, 'HIGH')`).
2. **Real weather calm baseline:** `HUB-MAA` (`19.32`) and `HUB-TYO` (`14.28`) reflect real Open-Meteo wind readings; zero discrete weather alerts were active at fetch time.
3. **dbt deprecation warning:** `dbt-core 1.13.0-b1` emits `MissingArgumentsPropertyInGenericTestDeprecation` (25 occurrences) for top-level generic test arguments (`values`, `to`, `field`). Non-fatal today; easy syntax migration before dbt v2.
4. **No dashboards or Airflow orchestration yet** (Phases 6 & 7).

## 6. Reproducible Commands (Inside `~/projects/supplypulse`)
```bash
cd dbt_supplypulse
../.venv/bin/dbt build --profiles-dir .
../.venv/bin/dbt docs generate --profiles-dir .
cd ..
PYTHONPATH=. .venv/bin/python -m pytest -q tests/integration/test_phase5_gold_dbt.py tests/integration/test_weather_alert_fixtures.py
```
