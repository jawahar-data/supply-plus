# SupplyPulse — Phase 1 Startup Validation (PowerShell)
# Run from the repository root after `docker compose --profile core up -d`.
# Prints actual health checks, schemas, Kafka topics, and live container memory usage.

$ErrorActionPreference = "Stop"

$expectedSchemas = @("bronze", "silver", "gold", "ops", "airflow_meta")
$expectedTopics = @(
    "weather.observations",
    "weather.alerts",
    "shipments.events",
    "inventory.snapshots",
    "suppliers.events",
    "warehouse.events",
    "dlq.events"
)

Write-Host "`n=== 1. Docker Engine Check ===" -ForegroundColor Cyan
docker info --format "ServerVersion={{.ServerVersion}} | OSType={{.OSType}} | CPUs={{.NCPU}} | MemTotalBytes={{.MemTotal}}"

Write-Host "`n=== 2. Container Status ===" -ForegroundColor Cyan
docker compose --profile core ps -a

Write-Host "`n=== 3. PostgreSQL Readiness & Schemas ===" -ForegroundColor Cyan
docker exec supplypulse-postgres pg_isready -U supplypulse -d supplypulse
$schemaOutput = docker exec supplypulse-postgres psql -U supplypulse -d supplypulse -t -A -c "SELECT schema_name FROM information_schema.schemata ORDER BY schema_name;"
$schemas = $schemaOutput -split "`r?`n" | Where-Object { $_ -ne "" }
foreach ($s in $expectedSchemas) {
    if ($schemas -contains $s) {
        Write-Host "[PASS] Schema exists: $s" -ForegroundColor Green
    } else {
        Write-Host "[FAIL] Missing schema: $s" -ForegroundColor Red
        exit 1
    }
}

Write-Host "`n=== 4. PostgreSQL Ops Tables ===" -ForegroundColor Cyan
docker exec supplypulse-postgres psql -U supplypulse -d supplypulse -c "\dt ops.*"

Write-Host "`n=== 5. Kafka Broker & Topics ===" -ForegroundColor Cyan
$topicOutput = docker exec supplypulse-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
$topics = $topicOutput -split "`r?`n" | Where-Object { $_ -ne "" }
foreach ($t in $expectedTopics) {
    if ($topics -contains $t) {
        Write-Host "[PASS] Topic exists: $t" -ForegroundColor Green
    } else {
        Write-Host "[FAIL] Missing topic: $t" -ForegroundColor Red
        exit 1
    }
}

Write-Host "`n=== 6. Kafka Topic Details ===" -ForegroundColor Cyan
docker exec supplypulse-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe

Write-Host "`n=== 7. Live Container Resource Usage (Actual Snapshot) ===" -ForegroundColor Cyan
docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}" supplypulse-postgres supplypulse-kafka

Write-Host "`nPhase 1 validation PASSED." -ForegroundColor Green
