# SupplyPulse — Supply Chain Disruption Intelligence Platform

> **Domain:** Automotive electronics supply chain (semiconductors, sensors & ECUs) across **10 India / APAC logistics hubs**  
> **Data Engineering Pattern:** Production-inspired **Bronze / Silver / Gold (Medallion)** platform runnable locally on a **16 GB RAM laptop** or in **AWS EC2 + S3**  
> **Live Demo (HTTPS, read-only):** [https://13-236-161-37.sslip.io](https://13-236-161-37.sslip.io) *(hosted on AWS EC2 `m7i-flex.large` while instance is active)*  
> **Status:** Phases 0–9 Complete, Published on GitHub, and Deployed Live on AWS (`EC2` + `S3` + `Caddy` auto-HTTPS)

---

## Business Problem & Solution

Automotive electronics supply chains rely on fragile Tier-1 semiconductor fabs, sensor manufacturers, and assembly plants spread across Asia-Pacific ports. Delays, port storms, stockouts, or warehouse bottlenecks often surface too late in siloed spreadsheets.

**SupplyPulse** unifies **real weather observations** with **deterministic simulated operational telemetry** into a single auditable, quality-gated intelligence platform that:
1. Captures real-time hub weather and simulated shipment, inventory, supplier, and warehouse streams via **Apache Kafka (KRaft)**.
2. Processes, cleans, deduplicates, geo-enriches, and isolates malformed payloads into a Dead-Letter Queue using **PySpark (`local[2]`)**.
3. Enforces **blocking vs non-blocking data quality gates** via **Great Expectations `1.25.0`** + SQL temporal invariants before any Gold data is published.
4. Computes an **explainable, deterministic disruption-risk score (`0–100`)** in **dbt (`dbt-core==1.12.8`)**, including a **critical Tier-1 supplier escalation override** so pure upstream supplier hubs (e.g., Tokyo) aren't hidden by composite score dilution.
5. Orchestrates every stage with **Apache Airflow `2.10.5` (`LocalExecutor`)**, retry callbacks, single-slot Spark concurrency, and a **fail-closed DQ gate**.
6. Visualizes risks, maps, shortages, and pipeline health in a **read-only Streamlit dashboard**, and archives Hive-partitioned Parquet datasets to **MinIO / AWS S3** with SHA-256 verification.

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources["1. Sources (Provenance Tagged)"]
        W["Open-Meteo API\n(REAL weather & derived alerts)"]
        S["Python Simulator\n(SIMULATED automotive ops)"]
    end

    subgraph Bus["2. Event Bus"]
        K["Apache Kafka 3.9.2 (KRaft)\n6 domain topics + dlq.events"]
    end

    subgraph Lake["3. Medallion Storage"]
        B["Bronze (Immutable)\nParquet + Postgres bronze.*"]
        SV["Silver (Cleaned & Geo-Linked)\nParquet + Postgres silver.*"]
        G["Gold (Star Schema & Risk Scores)\nPostgres gold.*"]
        O["S3 / MinIO Archive\nHive partitions + SHA-256 manifests"]
    end

    subgraph Compute["4. Processing, Quality & Orchestration"]
        SP["PySpark 3.5.5 (local[2])\nCheckpoint + DLQ + Geo-match"]
        GX["Great Expectations 1.25.0\nBlocking vs Warning Gates"]
        DBT["dbt-core 1.12.8 / postgres 1.11.0\nDims, Facts, Risk Scoring & Tests"]
        AF["Airflow 2.10.5 (LocalExecutor)\n7 DAGs + spark_pool (1 slot)"]
    end

    subgraph UI["5. Serving (Read-Only)"]
        ST["Streamlit Dashboard\nsupplypulse_reader (SELECT only)"]
    end

    W --> K
    S --> K
    K --> SP --> B --> SP --> SV
    SV --> GX
    B --> GX
    SV --> DBT --> G --> ST
    B --> O
    SV --> O
    AF -.-> W
    AF -.-> S
    AF -.-> SP
    AF -.-> GX
    AF -.-> DBT
    AF -.-> O
```

---

## Technology Stack (Exact Verified Versions)

| Layer | Technology & Version | Resource / Role Choice |
| --- | --- | --- |
| **Runtime** | WSL2 `Ubuntu-24.04`, Python `3.12.3`, Docker Compose v5 | Fast Linux ext4 mounts; `127.0.0.1` loopback bindings |
| **Streaming** | Apache Kafka `3.9.2` (KRaft mode) | Single broker, **no ZooKeeper** (`-Xmx512m`) |
| **Processing** | PySpark `3.5.5` + OpenJDK `17` | `local[2]`, `1g` driver, pre-cached Kafka JARs, `0 MB` idle |
| **Warehouse / Meta** | PostgreSQL `16-alpine` | Shared DB (`bronze`, `silver`, `gold`, `ops`, `airflow_meta`) |
| **Data Quality** | Great Expectations `1.25.0` + SQL invariants | Blocking vs warning severity, Data Docs, `ops.dq_*` history |
| **Transformation** | `dbt-core==1.12.8` + `dbt-postgres==1.11.0` | Stable release; `102` nodes/tests; `0` deprecations |
| **Orchestration** | Apache Airflow `2.10.5-python3.12` | `LocalExecutor`, sibling-container isolation, `spark_pool=1` |
| **Dashboard** | Streamlit `1.69.0`, Plotly `5.24.1`, PyDeck `0.9.4` | Read-only `supplypulse_reader` role (`59–94 MiB` RAM) |
| **Object Storage** | AWS S3 (`ap-southeast-2`, keyless EC2 IAM Role) & MinIO | Local S3-compatible testing + live Hive-partitioned AWS S3 archive |
| **Ingress / TLS** | Caddy `2-alpine` (Let's Encrypt auto-HTTPS) | Reverse proxy to read-only Streamlit (`80`/`443` only; `8501` closed) |
| **CI** | GitHub Actions (`.github/workflows/ci.yml`) | Lint, unit tests, Compose check, `dbt parse`, secret scan |

---

## Data Provenance (Real vs Simulated)

Every table, schema contract, and dashboard view explicitly separates real weather from simulated supply-chain operations using `data_origin` and `is_simulated_outcome`:

| Data Domain | `data_origin` | Source |
| --- | --- | --- |
| Hub weather observations | `real` | **Open-Meteo API** (10 hubs: Chennai, Bengaluru, Mumbai, Visakhapatnam, Nhava Sheva, Singapore, Tokyo, Osaka, Colombo, Port Klang) |
| Threshold weather alerts | `real_derived` | Deterministic wind/rain/heat/thunderstorm/pressure rules evaluated strictly on real Open-Meteo metrics |
| Shipments, inventory, suppliers, warehouses | `simulated` | Seeded Python generator (`normal`, `port_storm`, `supplier_halt`, `warehouse_congestion`) |
| Gold disruption-risk scores | `is_simulated_outcome = true` | `real_weather+simulated_ops` or `missing_weather+simulated_ops` — **never presented as real business disruptions** |

---

## Explainable Risk Scoring (0–100)

Computed deterministically in [`gold.fact_disruption_risk`](dbt_supplypulse/models/marts/fact_disruption_risk.sql) at grain `(hub_key, date_key, scenario)`:

$$\text{risk\_score} = \text{clamp}_{[0,100]}\!\big(0.25\,W + 0.25\,D + 0.20\,I + 0.15\,S + 0.15\,H\big)$$

- **$W$ — `weather_severity_score` (`25%`, real/real-derived):** Alert severity & continuous wind/rain/heat hazard. Missing weather defaults to `0.00` with explicit `weather_data_status = 'missing'` (never assumed clear).
- **$D$ — `shipment_delay_score` (`25%`, simulated):** Disrupted share (`delayed`/`customs_hold`) + avg positive delay vs 24h SLA.
- **$I$ — `inventory_shortage_score` (`20%`, simulated):** Days of supply relative to safety stock across automotive electronics SKUs.
- **$S$ — `supplier_disruption_score` (`15%`, simulated):** Capacity loss & status floor (`halted >= 90`, `degraded >= 50`).
- **$H$ — `warehouse_congestion_score` (`15%`, simulated):** Throughput loss & dock utilization (`disrupted >= 75`, `congested >= 45`).

**Critical-Supplier Escalation Override:** Pure upstream supplier hubs like Tokyo (`HUB-TYO`) have no local warehouses or inbound shipments, so a halted Tier-1 semiconductor supplier (`supplier_disruption_score=98.00`) yields a composite score of only `18.27` (`LOW`). SupplyPulse **preserves `risk_score` and `risk_category` unchanged** while setting `critical_supplier_escalation = true`, recording `escalation_reason`, and elevating **`operational_priority` to at least `HIGH`**.

---

## Failure Recovery & Reliability Demonstrated Live

All recovery paths were executed against the live local stack:
- **Malformed events → DLQ:** Invalid JSON, negative quantity, and tampered `data_origin` payloads preserved verbatim in `bronze.raw_events` (`is_valid = false`), excluded from Silver, and routed to `dlq.events`, `ops.dlq_records`, and `data/bronze/dlq_events/` (`0` pipeline crashes).
- **Idempotent replay:** Full Kafka replay (`--mode replay`) produced **`0` duplicate rows** across Bronze/Silver Parquet and PostgreSQL.
- **In-batch dedupe fix:** Caught a real `CardinalityViolation` from repeated Open-Meteo polls inside one Spark micro-batch and fixed it via in-batch `event_id` deduplication.
- **Interrupted Spark recovery:** Simulated mid-batch crash (`--fail-before-silver`) held the Structured Streaming checkpoint; retry attempt 2 recovered cleanly with exact row counts.
- **Fail-closed DQ gate:** Injected invalid silver clone failed `quality_validation` (`blocking_failed=2`) and blocked `gold_dbt_transformation` from publishing; also blocks Gold if GX crashes before writing `ops.dq_runs`.
- **MinIO retry & fault handling:** Interrupted upload recovered (`retries_used=1`), invalid credentials rejected (`SignatureDoesNotMatch`), unavailable endpoint failed cleanly (`EndpointConnectionError`).
- **Final E2E cross-phase catch:** Phase 9 final validation caught `STORAGE_BACKEND=minio` from Airflow's shared env leaking into `docker_spark_cmd()` without `S3_BUCKET`; pinned `-e STORAGE_BACKEND=local` inside `docker_spark_cmd()` and re-ran `supplypulse_end_to_end` (`p9_final_e2e_02`: **`success`, `154.11s`**) → `s3_archive_parquet` (`p9_final_archive_02`: **`success`, `13.42s`**).

---

## Actual Measured Local Results (`2026-12-24`)

> All metrics below are **actual measurements** from a `15.69 GB` RAM / 12-thread Windows laptop running WSL2 `Ubuntu-24.04` on small local datasets — **not** production-scale benchmarks.

### Benchmark Summary ([`docs/benchmarks/phase9_results.json`](docs/benchmarks/phase9_results.json))

| Workload | Measurement Type | Samples | Min / Mean / Max | Throughput / Notes |
| --- | --- | ---: | --- | --- |
| Event simulator (`70` events + schema check, dry-run) | Repeated | `n=3` | `0.167s` / **`0.175s`** / `0.184s` | `400.0` events/sec |
| Live Open-Meteo fetch (`10` hubs, dry-run) | **Single-run obs.** | `n=1` | **`1.438s`** | Public API latency varies |
| PySpark `local[2]` full replay (`567` Kafka rows, incl. JVM boot) | Repeated | `n=2` | `27.456s` / **`29.092s`** / `30.729s` | `19.5` rows/sec (dominated by ~20s JVM startup) |
| `dbt build` incremental (`102` nodes & tests) | Repeated | `n=2` | `9.695s` / **`9.702s`** / `9.710s` | `PASS=102 WARN=0 ERROR=0` |
| MinIO archive upload after replay (`17` objs, `310,711` B) | **Single-run obs.** | `n=1` | **`5.080s`** | Includes container boot |
| MinIO archive `--verify-only` (`17` objs, SHA-256 + Parquet read) | Repeated | `n=3` | `3.988s` / **`4.159s`** / `4.394s` | `4.09` objects/sec (incl. container boot) |
| Streamlit container restart → `/_stcore/health` `ok` | **Single-run obs.** | `n=1` | **`2.84s`** | Measured in Phase 7 |

### Container Memory Snapshot (All 6 Always-On Services Simultaneously)

| Container | CPU % | Memory Usage / Limit | Mem % |
| --- | ---: | --- | ---: |
| `supplypulse-airflow-webserver` | `0.13%` | `742.1 MiB / 1 GiB` | `72.47%` |
| `supplypulse-airflow-scheduler` | `96.81%` | `518.2 MiB / 1.25 GiB` | `40.49%` |
| `supplypulse-kafka` | `2.81%` | `387.4 MiB / 1.25 GiB` | `30.26%` |
| `supplypulse-streamlit` | `0.43%` | `92.57 MiB / 512 MiB` | `18.08%` |
| `supplypulse-minio` | `0.00%` | `75.32 MiB / 512 MiB` | `14.71%` |
| `supplypulse-postgres` | `5.75%` | `57.27 MiB / 768 MiB` | `7.46%` |

*(Combined steady-state: **`~1.83 GiB`**; transient PySpark `local[2]` adds `~475 MiB` while active and drops to `0 MiB` on exit.)*

### Test Suite Verification Summary
- Offline unit tests (`pytest tests/unit/` — Phases 2, 3, 8): **`15 passed`**
- GX synthetic `weather_alerts` fixtures: **`2 passed`**
- GX live Bronze/Silver gates: **`205/207 passed`, `0` blocking failures, `2` expected warnings** (`weather_alerts` empty calm weather; 3 DLQ records preserved in Bronze)
- Phase 4 negative fault injection: **`2 passed`**
- Phase 5 `dbt build`: **`102/102 passed`, `0` deprecation warnings**; integration tests: **`3 passed`**
- Phase 6 Airflow `LocalExecutor` suite: **`7/7 passed`** (E2E, ingestion retry, blocking DQ gate, Spark recovery, dbt retry, replay, RAM snapshot)
- Phase 7 Streamlit: read-only role verified, 1:1 PG metric parity, empty/disconnect handled, **`5/5` pages `AppTest` clean (`0` exceptions)**
- Phase 8 MinIO: **`17` objects / `1,104` rows** archived & SHA-256 verified, `s3_archive_parquet` DAG green, Phase 3 consistency reconciled 1:1

---

## Dashboard Screenshots

Captured live from the running read-only Streamlit container at `http://localhost:8501` (`supplypulse_reader`):

### 1. Executive Overview
![Executive Overview](docs/screenshots/01_executive_overview.png)

### 2. India / APAC Hub Risk Map
*Note: Interactive PyDeck hub markers rendered cleanly; external CARTO basemap tiles had not finished loading during headless capture.*
![India/APAC Hub Risk Map](docs/screenshots/02_india_apac_risk_map.png)

### 3. Shipment & Inventory Intelligence
![Shipment & Inventory Intelligence](docs/screenshots/03_shipment_inventory.png)

### 4. Pipeline Health & Data Quality
![Pipeline Health & Data Quality](docs/screenshots/04_pipeline_health_dq.png)

### 5. Risk Explainability
![Risk Explainability](docs/screenshots/05_risk_explainability.png)

---

## Live AWS Cloud Deployment (`ap-southeast-2`)

SupplyPulse is deployed 100% on AWS using a single **Ubuntu 24.04 `m7i-flex.large`** instance (2 vCPU / 8 GiB RAM + 4 GiB swap) via [`scripts/ec2_bootstrap.sh`](scripts/ec2_bootstrap.sh), with zero long-lived AWS keys stored on disk:

- **Public HTTPS Dashboard:** [https://13-236-161-37.sslip.io](https://13-236-161-37.sslip.io) (Caddy `2-alpine` + Let's Encrypt TLS → read-only Streamlit; ports `5432`, `29092`, and `8080` stay closed on `127.0.0.1`)
- **Keyless S3 Auth:** Least-privilege **EC2 IAM Instance Role** (`SupplyPulseEC2Role`, IMDSv2 hop limit `2`) writing to private `s3://supplypulse-archive/supplypulse/` (first local S3 upload verified `17` objects / `1,376` rows / `337,271` bytes; `0` retries)
- **Measured Live EC2 Runs:**
  - `supplypulse_end_to_end`: `success` in **~1m 46s** (real Open-Meteo → Kafka → PySpark → GX → dbt Gold)
  - `s3_archive_parquet`: `success` in **~6.2s** (EC2 IAM Role → S3 + SHA-256 verification)
  - Steady-state memory: **`2.2 GiB` used / `7.6 GiB` total** (`5.4 GiB` available, `68 KiB` swap)

> **Note:** The demo link stays online while the AWS Free Plan EC2 instance is running. If stopped/restarted without an Elastic IP, the public IPv4 (and `sslip.io` URL) updates.

---

## Quick Start (Clean Clone Inside WSL2 `Ubuntu-24.04`)

```bash
# 1. Clone into WSL2 ext4 (much faster than /mnt/c/ OneDrive)
git clone https://github.com/jawahar-data/supply-plus.git ~/projects/supplypulse && cd ~/projects/supplypulse

# 2. Create .env and generate a local Airflow Fernet key
cp .env.example .env
python3 -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
# Paste the output as AIRFLOW_FERNET_KEY in .env

# 3. Create Python 3.12 virtualenv for local CLI & tests
python3 -m venv .venv
.venv/bin/pip install -r ingestion/requirements-phase2.txt -r quality/requirements-phase4.txt -r dbt_supplypulse/requirements-phase5.txt

# 4. Build transient job images & start services
docker compose --profile core --profile spark --profile tools build spark-job tools-job
docker compose --profile core --profile minio --profile airflow --profile app up -d --build

# 5. Open UIs (loopback only)
# Airflow:   http://localhost:8080  (see .env AIRFLOW_ADMIN_USER / AIRFLOW_ADMIN_PASSWORD)
# Streamlit: http://localhost:8501  (read-only supplypulse_reader)
# MinIO:     http://localhost:9001  (see .env MINIO_ROOT_USER / MINIO_ROOT_PASSWORD)
```

---

## Documentation & Runbooks

- [Demo Walkthrough (5–7 min)](docs/demo-walkthrough.md)
- [Security, Versions & Operations Guide](docs/runbooks/security-and-ops.md)
- Phase Runbooks: [Phase 1](docs/runbooks/phase1-setup.md) · [Phase 2](docs/runbooks/phase2-ingestion.md) · [Phase 3](docs/runbooks/phase3-bronze-silver.md) · [Phase 4](docs/runbooks/phase4-data-quality.md) · [Phase 5](docs/runbooks/phase5-gold-dbt.md) · [Phase 6](docs/runbooks/phase6-airflow.md) · [Phase 7](docs/runbooks/phase7-streamlit.md) · [Phase 8](docs/runbooks/phase8-s3-minio.md)
- [AWS S3 IAM & Lifecycle Templates](infra/aws/README.md)

---

## Known Limitations & Future Improvements

- **Local-dev Docker socket:** Airflow mounts `/var/run/docker.sock` to spawn isolated sibling containers on one laptop. Replace with `KubernetesPodOperator` / ECS / MWAA in production.
- **No real operational feeds:** Shipment, inventory, supplier, and warehouse events are synthetic automotive-electronics simulations — only Open-Meteo weather is live.
- **Spark replay UUID rotation:** PySpark atomic rewrites produce new Parquet part UUIDs; run `s3_archiver` upload (not just `--verify-only`) after full replays.
- **Future enhancements:** Add automated downstream supplier-to-plant risk propagation, Great Expectations datasource `search_path` migration before GX 2.x, real-time Kafka UI/Prometheus metrics, ML anomaly detection benchmarked against the deterministic rule baseline, and optional AWS S3 deployment with Terraform.
