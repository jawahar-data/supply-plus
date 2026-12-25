# SupplyPulse — Portfolio Demo Walkthrough (5–7 Minutes)

> Always state upfront during the demo: **weather observations are REAL (Open-Meteo)**, while **shipment, inventory, supplier, warehouse, and risk outcomes are SIMULATED** automotive-electronics scenarios — never real business disruptions.

---

## 1. Normal Pipeline Execution (~1 min)
1. Show `http://localhost:8080` (**Airflow UI**) — point out the **7 modular DAGs**, zero import errors, and single-slot `spark_pool` preventing overlapping Spark runs on a 16 GB laptop.
2. Trigger **`supplypulse_end_to_end`** with `{"scenario": "normal", "seed": 500, "shipments": 12}` (or show completed run `p6r3_t1_e2e`).
3. Highlight the dependency graph: `[weather_ingestion, simulated_events_generation] -> bronze_silver_processing -> quality_validation -> gold_dbt_transformation`.
4. Show the `supplypulse-streamlit` Executive Overview (`http://localhost:8501`) — low baseline scores on `normal` scenario and the **REAL vs SIMULATED provenance banner** at the top of every page.

## 2. Injected Malformed Event & DLQ Isolation (~1 min)
1. Explain how Phase 3 reuses Phase 2's strict Draft 2020-12 JSON Schemas directly.
2. Run:
   ```bash
   PYTHONPATH=. .venv/bin/python -m ingestion.event_simulator.simulator \
     --seed 99 --scenario normal --inject-bad-events 3
   ```
3. Run Spark (`docker compose --profile core --profile spark run --rm spark-job --mode stream`).
4. Query PostgreSQL to show malformed JSON preserved verbatim in **`bronze.raw_events` (`is_valid = false`, `raw_payload IS NULL`)**, excluded cleanly from **Silver**, and routed to **`ops.dlq_records`**, **`data/bronze/dlq_events/`**, and Kafka topic **`dlq.events`** without crashing the pipeline.

## 3. Airflow Retry & Checkpoint Recovery (~1 min)
1. Open Airflow → **`bronze_silver_processing`** → show run `p6r5_t4_spark_recover` (`try=1` failed with `--fail-before-silver` → `try=2` recovered cleanly via Spark Structured Streaming checkpoint!).
2. Open **`ops.pipeline_runs`** in SQL or on **Page 4 (Pipeline Health & DQ)** in Streamlit — show how `on_retry_callback` logs intermediate `up_for_retry` attempts alongside final `success`.

## 4. Blocking Data-Quality Failure Protecting Gold (~1 min)
1. Show run `p6r5_t3_gx_fail` (`quality_validation` detected `blocking_failed=2` on isolated clone `dq_p6_b_ca2f6a` with negative quantity & invalid hub).
2. Show **`p6r5_t3_gold_blocked`**: `gold_dbt_transformation` stopped immediately at **`check_blocking_dq_gate`** (fail-closed — also blocks Gold if GX crashes before writing `ops.dq_runs`!).
3. Open **GX Data Docs** (`quality/great_expectations/gx/uncommitted/data_docs/local_site/index.html`) to show blocking checks vs non-blocking warnings.

## 5. Critical-Supplier Escalation (`HUB-TYO` Override) (~1 min)
1. In Streamlit, open **Page 2 (India/APAC Risk Map)** — point out the **red outer ring** on **Tokyo (`HUB-TYO`)**.
2. Open **Page 5 (Risk Explainability)** → select **`HUB-TYO | supplier_halt`**.
3. Walk through the engineering insight:
   - Tokyo's composite `risk_score` is **`18.27` (`LOW`)** because Tokyo has no local warehouses or inbound shipments under fixed `15%` weight.
   - `supplier_disruption_score` is **`98.00`** (Tier-1 semiconductor supplier halted).
   - SupplyPulse **preserves** `risk_score` & `risk_category` unchanged while raising **`critical_supplier_escalation = true`** and **`operational_priority = HIGH`**, with an explicit `escalation_reason`!

## 6. Pipeline Health & MinIO Archive (~1 min)
1. Open **Page 4 (Pipeline Health & DQ)** — review data freshness by `data_origin`, DLQ summary, blocking vs warning GX checks, and Airflow retry history.
2. Open MinIO Console (`http://localhost:9001`) — browse `supplypulse-local/supplypulse/` showing Hive partitions (`ingest_date=`, `failed_date=`, `event_date=`, `event_type=`) and `_manifests/archive_*.json` SHA-256 verification manifests.
