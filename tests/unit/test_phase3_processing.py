"""Unit tests for SupplyPulse Phase 3 storage adapter, geo enrichment, and Bronze/Silver/DLQ contracts."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from ingestion.common import SchemaRegistry, load_hubs
from ingestion.event_simulator.simulator import build_invalid_payloads, generate_simulated_batch
from processing.contracts import classify_kafka_record
from processing.geo import find_nearest_hub, haversine_km
from processing.storage import StorageConfig


def test_storage_config_local_and_s3_switch(tmp_path: Path) -> None:
    local_cfg = StorageConfig.from_env({"STORAGE_BACKEND": "local", "DATA_ROOT": str(tmp_path)})
    assert local_cfg.dataset_uri("bronze", "raw_events").startswith("file://")
    assert local_cfg.dataset_uri("silver", "shipment_events").endswith("/silver/shipment_events")
    assert local_cfg.spark_hadoop_conf() == {}

    s3_cfg = StorageConfig.from_env(
        {
            "STORAGE_BACKEND": "s3",
            "S3_BUCKET": "my-supplypulse-lake",
            "S3_PREFIX": "prod",
            "AWS_REGION": "ap-south-1",
        }
    )
    assert s3_cfg.dataset_uri("bronze", "raw_events") == "s3a://my-supplypulse-lake/prod/bronze/raw_events"
    assert s3_cfg.dataset_uri("silver", "shipment_events") == "s3a://my-supplypulse-lake/prod/silver/shipment_events"
    assert "spark.hadoop.fs.s3a.impl" in s3_cfg.spark_hadoop_conf()

    with pytest.raises(ValueError):
        StorageConfig.from_env({"STORAGE_BACKEND": "s3"})


def test_haversine_and_nearest_hub() -> None:
    hubs = load_hubs()
    # Chennai to Bengaluru ~290 km straight-line
    dist = haversine_km(13.0827, 80.2707, 12.9716, 77.5946)
    assert 280.0 <= dist <= 300.0

    # Point right next to Singapore hub
    loc_id, hub_name, nearest_dist = find_nearest_hub(1.27, 103.82, hubs)
    assert loc_id == "HUB-SIN"
    assert "Singapore" in hub_name
    assert nearest_dist < 5.0


def test_classify_valid_shipment_enriches_nearest_hub() -> None:
    hubs = load_hubs()
    registry = SchemaRegistry()
    batch = generate_simulated_batch(seed=42, scenario="port_storm", shipments_count=2)
    key, payload = batch["shipments.events"][0]

    bronze, silver, dlq = classify_kafka_record(
        topic="shipments.events",
        partition=0,
        offset=10,
        key=key,
        raw_bytes=json.dumps(payload).encode("utf-8"),
        kafka_ts_iso="2026-12-24T10:56:21Z",
        ingested_at_iso="2026-12-24T11:00:00Z",
        batch_id="test-batch-1",
        hubs=hubs,
        registry=registry,
    )

    assert dlq is None
    assert bronze["is_valid"] is True
    assert bronze["data_origin"] == "simulated"
    assert json.loads(bronze["raw_text"]) == payload

    assert silver is not None
    assert silver["nearest_location_id"].startswith("HUB-")
    assert silver["nearest_hub_distance_km"] >= 0.0
    assert silver["event_date"] == payload["event_ts"][:10]


def test_classify_malformed_and_schema_invalid_records_preserve_bronze_and_route_dlq() -> None:
    hubs = load_hubs()
    registry = SchemaRegistry()
    bad_payloads = build_invalid_payloads(3, seed=99)

    for idx, (topic, key, raw) in enumerate(bad_payloads):
        bronze, silver, dlq = classify_kafka_record(
            topic=topic,
            partition=0,
            offset=idx,
            key=key,
            raw_bytes=raw.encode("utf-8"),
            kafka_ts_iso="2026-12-24T11:05:00Z",
            ingested_at_iso="2026-12-24T11:06:00Z",
            batch_id="test-bad-1",
            hubs=hubs,
            registry=registry,
        )
        assert silver is None
        assert bronze["is_valid"] is False
        assert bronze["raw_text"] == raw  # Bronze preserves exact source payload
        assert dlq is not None
        registry.validate("dlq.events", dlq)
        assert dlq["source_topic"] == topic
