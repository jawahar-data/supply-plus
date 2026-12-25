# Phase 2 Runbook — Data Contracts & Dual Ingestion

## 1. Scope & Provenance Separation

- **Theme:** Automotive electronics supply chain (semiconductors, sensors, ECUs)
- **India/APAC hubs (10):** Chennai (`HUB-MAA`), Bengaluru (`HUB-BLR`), Mumbai (`HUB-BOM`), Visakhapatnam (`HUB-VTZ`), Nhava Sheva/JNPT (`HUB-NSA`), Singapore (`HUB-SIN`), Tokyo (`HUB-TYO`), Osaka (`HUB-OSA`), Colombo (`HUB-CMB`), Port Klang (`HUB-PKG`).
- **Provenance locked by Draft 2020-12 JSON Schemas (`additionalProperties: false`, UTC `Z` timestamps):**
  - `weather.observations` → `data_origin = "real"` (Open-Meteo API)
  - `weather.alerts` → `data_origin = "real_derived"` (deterministic threshold rules on real Open-Meteo readings)
  - `shipments.events`, `inventory.snapshots`, `suppliers.events`, `warehouse.events` → `data_origin = "simulated"` (seeded automotive electronics generator)
  - `dlq.events` → reserved for malformed/invalid payloads (Phase 3)

## 2. Actual Phase 2 Validation Results (`2026-12-24`)

Executed inside `Ubuntu-24.04` at `~/projects/supplypulse` using isolated Python `3.12.3` `.venv`:

- **Unit tests (`pytest`):** **`9 passed in 1.32s`** (`tests/unit/test_phase2_ingestion.py`)
- **Real Open-Meteo API fetch:** `Fetched real weather for 10 hubs from Open-Meteo in 827ms (attempt 1/3)` → validated `10` real observations, `0` real-derived alerts (no active threshold breaches at fetch time `2026-12-24T10:56:19Z`) → Kafka publish `delivered=10 failed=0`.
- **Simulated automotive electronics batch (`seed=42`, `scenario=port_storm`):** validated `70` simulated events → Kafka publish `delivered=70 failed=0`.
- **Fix applied during validation:** updated `scripts/validate_phase2.py` from consumer-group `subscribe()` (which timed out during the cold broker's initial coordinator rebalance) to direct `TopicPartition` assignment with watermark offsets.
- **Kafka contract & provenance check (`scripts/validate_phase2.py`):**

| Topic | Total | Valid | Invalid | `data_origin` Breakdown |
| --- | ---: | ---: | ---: | --- |
| `weather.observations` | `10` | `10` | `0` | `real=10` |
| `weather.alerts` | `0` | `0` | `0` | `-` |
| `shipments.events` | `24` | `24` | `0` | `simulated=24` |
| `inventory.snapshots` | `36` | `36` | `0` | `simulated=36` |
| `suppliers.events` | `6` | `6` | `0` | `simulated=6` |
| `warehouse.events` | `4` | `4` | `0` | `simulated=4` |

- **Actual `docker stats --no-stream` snapshot after Phase 2 ingestion:**

| Container | CPU % | Memory Usage / Limit | Mem % |
| --- | --- | --- | --- |
| `supplypulse-postgres` | `0.00%` | `33.45 MiB / 768 MiB` | `4.36%` |
| `supplypulse-kafka` | `6.66%` | `337.2 MiB / 1.25 GiB` | `26.34%` |

## 3. Useful Commands (Inside `~/projects/supplypulse`)

```bash
# Re-run unit tests
PYTHONPATH=. .venv/bin/python -m pytest -q tests/unit/test_phase2_ingestion.py

# Fetch real Open-Meteo weather (add --dry-run to test without publishing)
PYTHONPATH=. .venv/bin/python -m ingestion.weather_collector.collector

# Emit a deterministic simulated scenario (normal | port_storm | supplier_halt | warehouse_congestion)
PYTHONPATH=. .venv/bin/python -m ingestion.event_simulator.simulator --seed 42 --scenario supplier_halt

# Inject intentional bad payloads for Phase 3 DLQ testing (run only when testing DLQ!)
PYTHONPATH=. .venv/bin/python -m ingestion.event_simulator.simulator --seed 99 --scenario normal --inject-bad-events 3

# Validate Kafka contents, v1 JSON Schemas, UTC timestamps & provenance
PYTHONPATH=. .venv/bin/python scripts/validate_phase2.py
```
