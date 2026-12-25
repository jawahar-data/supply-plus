# Phase 7 Runbook — SupplyPulse Streamlit Dashboard

## 1. Security & Architecture
- **URL:** `http://localhost:8501` (bound strictly to `127.0.0.1:8501`).
- **Image:** `supplypulse/streamlit:1.0` (`python:3.12-slim-bookworm`, `mem_limit: 512m`, `cpus: "1.0"`).
- **Read-only access:** Uses dedicated least-privilege PostgreSQL role **`supplypulse_reader`** (`docker/postgres/init/04_dashboard_readonly_role.sql`) with `SELECT` only on `gold`, `silver`, and `ops`, plus `default_transaction_read_only=on` on both the role and every connection (`readonly=True`).
- **Caching & resilience:** `@st.cache_data(ttl=30)` with sidebar **Refresh Data** button; every query returns a typed `QueryResult(df, error)` so empty tables and DB disconnects render clear notices instead of stack traces.
- **Provenance labeling:** Shared banner on all 5 pages explicitly distinguishes **REAL Open-Meteo weather** from **SIMULATED automotive electronics events and risk outcomes**.

## 2. Pages (`dashboard/streamlit_app/`)
1. **`Home.py` — Executive Overview:** KPIs (hub-scenario rows, composite high/critical, critical-supplier escalations, operational priority high/critical, avg/max score), scenario stacked bar chart, real Open-Meteo snapshot, risk outcomes table.
2. **`pages/1_India_APAC_Risk_Map.py` — India/APAC Risk Map:** PyDeck interactive map with hub pins colored by operational priority, red outer ring for critical Tier-1 escalations, hover tooltips, hub-level drill-down with latest real weather.
3. **`pages/2_Shipment_Inventory_Intelligence.py` — Shipment & Inventory Intelligence:** Tabbed view for shipment delays (box plot), inventory shortages (days-of-supply vs 4-day safety-stock line), and warehouse congestion (throughput vs dock utilization scatter).
4. **`pages/3_Pipeline_Health_Data_Quality.py` — Pipeline Health & Data Quality:** Data freshness by table & origin, GX run history, blocking failures vs warnings detail view, DLQ summary, Airflow execution & retry history.
5. **`pages/4_Risk_Explainability.py` — Risk Explainability:** Per-hub-scenario inspector showing all 5 component scores (0–100), weighted contributions, preserved composite score vs elevated `operational_priority`, `escalation_reason`, explicit `weather=missing` warning, and composite-vs-supplier scatter.

## 3. Actual Phase 7 Verification Results (`2026-12-24`)
- **Startup time (`docker restart` → `/_stcore/health` = `ok`):** **`2.84s`**.
- **Automated live verification (`scripts/verify_phase7_live.py`):**
  - `[PASS]` `supplypulse_reader` rejected `INSERT` (`ReadOnlySqlTransaction` / `InsufficientPrivilege`).
  - `[PASS]` Gold metrics match PostgreSQL 1:1 (`rows=36`, `escalations=1`, `HUB-TYO` `supplier_halt`: `risk_category='LOW'`, `critical_supplier_escalation=true`, `operational_priority='HIGH'`).
  - `[PASS]` Retry history (`up_for_retry`) & blocking DQ failures visible (`runs=74`, `dq_runs=7`).
  - `[PASS]` All 7 secondary queries returned live data.
  - `[PASS]` Empty filter (`nonexistent_scenario`) & disconnected DB (`port=54399`) handled gracefully without crashes.
  - `[PASS]` All 5 multipage views rendered cleanly via `streamlit.testing.v1.AppTest` (`0` exceptions).
- **Live `docker stats --no-stream` (all 5 always-on containers running together):**

| Container | CPU % | Memory Usage / Limit | Mem % |
| --- | ---: | --- | ---: |
| `supplypulse-streamlit` | `0.45%` | `59.36 MiB / 512 MiB` | `11.59%` |
| `supplypulse-airflow-webserver` | `0.06%` | `769.9 MiB / 1 GiB` | `75.19%` |
| `supplypulse-airflow-scheduler` | `1.58%` | `488.1 MiB / 1.25 GiB` | `38.13%` |
| `supplypulse-kafka` | `1.14%` | `428.6 MiB / 1.25 GiB` | `33.49%` |
| `supplypulse-postgres` | `0.77%` | `53.1 MiB / 768 MiB` | `6.91%` |

*(Combined steady-state across all 5 running services: **`~1.80 GiB`**!)*

### Visual Screenshot Status (Honest Note)
- **Live browser screenshots were not captured automatically** because Chrome remote debugging was unavailable (`DevToolsActivePort` not found).
- All 5 pages were verified headlessly via `streamlit.testing.v1.AppTest` (`0` exceptions) and HTTP `/_stcore/health` returned `ok`. Open **`http://localhost:8501`** directly in your browser to inspect visually and capture portfolio screenshots.

## 4. Startup & Stop Commands (Inside `~/projects/supplypulse`)
```bash
# Start dashboard alongside core services (Add --profile airflow if needed)
docker compose --profile core --profile app up -d streamlit

# Open in browser
# http://localhost:8501

# Run full Phase 7 live verification
.venv/bin/python scripts/verify_phase7_live.py

# Stop dashboard cleanly
docker compose --profile core --profile app stop streamlit
```
