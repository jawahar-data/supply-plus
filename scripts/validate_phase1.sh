#!/usr/bin/env bash
# SupplyPulse — Phase 1 Startup Validation (WSL2 / Linux / macOS)
# Run from the repository root after `docker compose --profile core up -d`.
set -euo pipefail

EXPECTED_SCHEMAS=("bronze" "silver" "gold" "ops" "airflow_meta")
EXPECTED_TOPICS=(
  "weather.observations"
  "weather.alerts"
  "shipments.events"
  "inventory.snapshots"
  "suppliers.events"
  "warehouse.events"
  "dlq.events"
)

echo ""
echo "=== 1. Docker Engine Check ==="
docker info --format 'ServerVersion={{.ServerVersion}} | OSType={{.OSType}} | CPUs={{.NCPU}} | MemTotalBytes={{.MemTotal}}'

echo ""
echo "=== 2. Container Status ==="
docker compose --profile core ps -a

echo ""
echo "=== 3. PostgreSQL Readiness & Schemas ==="
docker exec supplypulse-postgres pg_isready -U supplypulse -d supplypulse
SCHEMAS="$(docker exec supplypulse-postgres psql -U supplypulse -d supplypulse -t -A -c 'SELECT schema_name FROM information_schema.schemata ORDER BY schema_name;')"
for s in "${EXPECTED_SCHEMAS[@]}"; do
  if echo "${SCHEMAS}" | grep -qx "${s}"; then
    echo "[PASS] Schema exists: ${s}"
  else
    echo "[FAIL] Missing schema: ${s}" >&2
    exit 1
  fi
done

echo ""
echo "=== 4. PostgreSQL Ops Tables ==="
docker exec supplypulse-postgres psql -U supplypulse -d supplypulse -c '\dt ops.*'

echo ""
echo "=== 5. Kafka Broker & Topics ==="
TOPICS="$(docker exec supplypulse-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list)"
for t in "${EXPECTED_TOPICS[@]}"; do
  if echo "${TOPICS}" | grep -qx "${t}"; then
    echo "[PASS] Topic exists: ${t}"
  else
    echo "[FAIL] Missing topic: ${t}" >&2
    exit 1
  fi
done

echo ""
echo "=== 6. Kafka Topic Details ==="
docker exec supplypulse-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe

echo ""
echo "=== 7. Live Container Resource Usage (Actual Snapshot) ==="
docker stats --no-stream --format 'table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}' supplypulse-postgres supplypulse-kafka

echo ""
echo "Phase 1 validation PASSED."
