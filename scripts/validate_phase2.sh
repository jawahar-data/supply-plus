#!/usr/bin/env bash
# SupplyPulse — Phase 2 Unit Tests + Live Dual Ingestion Validation
set -euo pipefail

PYTHON_BIN="${PYTHON_BIN:-.venv/bin/python}"
BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-localhost:29092}"

echo "=== 1. Unit Tests (pytest) ==="
PYTHONPATH=. "${PYTHON_BIN}" -m pytest -q tests/unit/test_phase2_ingestion.py

echo ""
echo "=== 2. Real Open-Meteo Weather Collection (10 India/APAC Hubs) ==="
PYTHONPATH=. "${PYTHON_BIN}" -m ingestion.weather_collector.collector \
  --bootstrap-servers "${BOOTSTRAP}"

echo ""
echo "=== 3. Simulated Automotive Electronics Events (seed=42, scenario=port_storm) ==="
PYTHONPATH=. "${PYTHON_BIN}" -m ingestion.event_simulator.simulator \
  --bootstrap-servers "${BOOTSTRAP}" \
  --seed 42 \
  --scenario port_storm \
  --shipments 24

echo ""
echo "=== 4. Kafka Provenance & Schema Contract Check ==="
PYTHONPATH=. "${PYTHON_BIN}" scripts/validate_phase2.py \
  --bootstrap-servers "${BOOTSTRAP}"

echo ""
echo "=== 5. Live Core Container Snapshot ==="
docker stats --no-stream --format 'table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}' supplypulse-postgres supplypulse-kafka
