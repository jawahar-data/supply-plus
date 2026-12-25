# Phase 1 Runbook — Core Infrastructure & Environment Compatibility

## 1. Pre-Flight Compatibility Check (Recorded Actual Results)

Measured on this machine before installing or starting anything:

| Item | Actual Result | Notes |
| --- | --- | --- |
| **Host RAM** | `15.69 GB` | 12 logical processors |
| **C: Free Disk** | `97.42 GB` free (`209.58 GB` used) | Ample for core images + named volumes |
| **Windows Python** | `3.14.3` (default) & `3.13` (WindowsApps) | **Incompatible with Airflow 2.10.x** (supports up to Python **3.12**) |
| **Docker CLI** | `29.5.2` / Compose `v5.1.4` | Installed; daemon was **Stopped** during audit |
| **WSL2 Distros** | `docker-desktop` (default, Stopped), `Ubuntu-24.04` (Stopped) | `Ubuntu-24.04` is ideal for hosting the repo |
| **`.wslconfig`** | Not present (`False`) | Recommended below to cap WSL2 RAM cleanly |
| **Git** | `2.52.0.windows.1` | Repo not initialized with `.git` yet |

### Airflow 2.10.x Compatibility Decision
- Latest documented `apache/airflow` 2.10.x patch image with Python 3.12 is **`apache/airflow:2.10.5-python3.12`** (Airflow 2.10.x does **not** support Python 3.13 or 3.14).
- **Mitigation:** Do **not** install Airflow on Windows host Python 3.14/3.13. In Phase 6, Airflow will run strictly inside Docker (`apache/airflow:2.10.5-python3.12`). For any local Python tooling in Phases 2–5, use a **Python 3.12** virtual environment inside `Ubuntu-24.04` (WSL2) or Docker containers.

---

## 2. Recommended: Move Repo from OneDrive to WSL2 Filesystem

Keeping the project under `OneDrive\Documents` slows bind mounts and triggers background cloud sync contention. Move/copy it into `Ubuntu-24.04`:

1. **Optional `.wslconfig` memory cap** (PowerShell, creates `C:\Users\<you>\.wslconfig`):
   ```ini
   [wsl2]
   memory=8GB
   swap=2GB
   processors=6
   ```
   After creating or editing `.wslconfig`, run `wsl --shutdown` once before starting Docker Desktop.

2. **Copy project into WSL2 (`Ubuntu-24.04` terminal):**
   ```bash
   mkdir -p ~/projects/supplypulse
   cp -a "/mnt/c/Users/jawahar/OneDrive/Documents/pipeline problem resolver/." ~/projects/supplypulse/
   cd ~/projects/supplypulse
   chmod +x scripts/validate_phase1.sh
   python3 --version   # Confirm Ubuntu 24.04 ships Python 3.12.x
   ```

3. **Docker Desktop setting:** Enable **Settings → Resources → WSL Integration → `Ubuntu-24.04`**, then start Docker Desktop.

---

## 3. Starting & Validating Phase 1 (Core Profile)

Run from the repository root (either WSL2 bash or Windows PowerShell):

```bash
# 1. Create local env file and change POSTGRES_PASSWORD if desired
cp .env.example .env

# 2. Validate compose syntax before pulling/starting
docker compose --profile core config --quiet

# 3. Start PostgreSQL + Kafka (KRaft) + one-shot topic bootstrap
docker compose --profile core up -d

# 4. Run startup validation & record actual resource usage
./scripts/validate_phase1.sh
```

*(On Windows PowerShell, use `Copy-Item .env.example .env` and `.\scripts\validate_phase1.ps1`.)*

---

## 4. Safe Stop & Reset Commands

- **Pause without losing data (keeps named volumes):**
  ```bash
  docker compose --profile core down
  ```
- **Full wipe including PostgreSQL & Kafka volumes (destructive — re-runs init SQL next boot):**
  ```bash
  docker compose --profile core down -v
  ```
  > Note: `docker/postgres/init/01_init_schemas.sql` only executes automatically when `supplypulse_pg_data` is empty.

---

## 5. Actual Phase 1 Startup & Validation Results (2026-12-24)

Run inside `Ubuntu-24.04` at `~/projects/supplypulse` (Python `3.12.3`, Docker Engine `29.5.2`, Compose `v5.1.4`, Docker RAM allocated `8163246080` bytes ≈ `7.60 GiB`):

- **Image fix applied during startup:** `apache/kafka:3.9` does not exist on Docker Hub; pinned to **`apache/kafka:3.9.2`**.
- **Container status:**
  - `supplypulse-postgres` (`postgres:16-alpine`): `Up (healthy)` on `127.0.0.1:5432`
  - `supplypulse-kafka` (`apache/kafka:3.9.2` KRaft): `Up (healthy)` on `127.0.0.1:29092`
  - `supplypulse-kafka-init`: `Exited (0)` (created all 7 topics cleanly)
- **PostgreSQL checks:** `pg_isready` accepting connections; schemas `bronze`, `silver`, `gold`, `ops`, `airflow_meta` present; tables `ops.pipeline_runs` and `ops.dlq_records` present.
- **Kafka topic checks (`RF=1`, `retention.bytes=536870912`):** `weather.observations` (1), `weather.alerts` (1), `shipments.events` (3), `inventory.snapshots` (3), `suppliers.events` (2), `warehouse.events` (2), `dlq.events` (1).
- **Live idle `docker stats --no-stream` snapshot (before any workload/ingestion):**

| Container | CPU % | Actual Memory Usage / Limit | Mem % |
| --- | --- | --- | --- |
| `supplypulse-postgres` | `0.05%` | `31.93 MiB / 768 MiB` | `4.16%` |
| `supplypulse-kafka` | `3.06%` | `282.9 MiB / 1.25 GiB` | `22.10%` |

*(Combined idle container usage right after boot: ~`314.8 MiB`. Note: memory usage will grow once events flow, Airflow/Spark run, and JVM/Postgres caches warm up.)*
