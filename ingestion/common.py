"""Shared utilities for SupplyPulse Phase 2 ingestion producers.

Provides UTC timestamp normalization, Draft 2020-12 JSON Schema validation,
structured logging, config loading, and a lightweight Kafka producer wrapper.
"""

from __future__ import annotations

import hashlib
import json
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker

REPO_ROOT = Path(__file__).resolve().parent.parent
HUBS_PATH = REPO_ROOT / "config" / "locations" / "hubs.json"
MASTER_SEED_PATH = REPO_ROOT / "config" / "locations" / "master_seed.json"
SCHEMAS_DIR = REPO_ROOT / "config" / "schemas"

TOPIC_SCHEMA_MAP: dict[str, str] = {
    "weather.observations": "weather.observations.v1.json",
    "weather.alerts": "weather.alerts.v1.json",
    "shipments.events": "shipments.events.v1.json",
    "inventory.snapshots": "inventory.snapshots.v1.json",
    "suppliers.events": "suppliers.events.v1.json",
    "warehouse.events": "warehouse.events.v1.json",
    "dlq.events": "dlq.events.v1.json",
}


def setup_logger(name: str, level: str = "INFO") -> logging.Logger:
    """Configure a concise UTC-timestamped logger to stdout."""
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        formatter = logging.Formatter(
            fmt="%(asctime)sZ | %(levelname)s | %(name)s | %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%S",
        )
        formatter.converter = lambda *args: datetime.now(timezone.utc).timetuple()
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))
    logger.propagate = False
    return logger


def utc_now() -> datetime:
    """Return current timezone-aware UTC datetime."""
    return datetime.now(timezone.utc)


def to_utc_iso(dt: datetime | str) -> str:
    """Normalize a datetime or ISO-8601 string to UTC ISO format ending in 'Z'."""
    if isinstance(dt, str):
        raw = dt.strip()
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        parsed = datetime.fromisoformat(raw)
    else:
        parsed = dt

    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    else:
        parsed = parsed.astimezone(timezone.utc)
    return parsed.replace(microsecond=0).isoformat().replace("+00:00", "Z")


def deterministic_event_id(prefix: str, *parts: Any) -> str:
    """Generate a reproducible ID from explicit event attributes."""
    digest = hashlib.sha256("|".join(str(p) for p in parts).encode("utf-8")).hexdigest()[:16]
    return f"{prefix}-{digest}"


def load_json(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def load_hubs(path: Path = HUBS_PATH) -> list[dict[str, Any]]:
    return load_json(path)["hubs"]


def load_master_seed(path: Path = MASTER_SEED_PATH) -> dict[str, Any]:
    return load_json(path)


class SchemaRegistry:
    """Loads and caches Draft 2020-12 JSON Schema validators for Kafka topics."""

    def __init__(self, schemas_dir: Path = SCHEMAS_DIR) -> None:
        self._schemas_dir = schemas_dir
        self._validators: dict[str, Draft202012Validator] = {}

    def get_validator(self, topic: str) -> Draft202012Validator:
        if topic not in self._validators:
            filename = TOPIC_SCHEMA_MAP.get(topic)
            if not filename:
                raise ValueError(f"No schema registered for topic '{topic}'")
            schema = load_json(self._schemas_dir / filename)
            self._validators[topic] = Draft202012Validator(
                schema,
                format_checker=FormatChecker(),
            )
        return self._validators[topic]

    def validate(self, topic: str, payload: dict[str, Any]) -> None:
        validator = self.get_validator(topic)
        validator.validate(payload)


class KafkaEventPublisher:
    """Thin wrapper over confluent_kafka.Producer with delivery tracking."""

    def __init__(self, bootstrap_servers: str, logger: logging.Logger) -> None:
        from confluent_kafka import Producer  # lazy import so unit tests need no broker

        self._logger = logger
        self._delivered = 0
        self._failed = 0
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "acks": "all",
                "enable.idempotence": True,
                "compression.type": "lz4",
                "linger.ms": 20,
                "retries": 3,
            }
        )

    def _on_delivery(self, err: Any, msg: Any) -> None:
        if err is not None:
            self._failed += 1
            self._logger.error("Kafka delivery failed on %s: %s", msg.topic(), err)
        else:
            self._delivered += 1

    def publish_json(self, topic: str, key: str, payload: dict[str, Any]) -> None:
        self.publish_raw(topic, key, json.dumps(payload, separators=(",", ":")))

    def publish_raw(self, topic: str, key: str, raw_value: str) -> None:
        self._producer.produce(
            topic=topic,
            key=key.encode("utf-8"),
            value=raw_value.encode("utf-8"),
            callback=self._on_delivery,
        )
        self._producer.poll(0)

    def flush(self, timeout_s: float = 15.0) -> tuple[int, int]:
        remaining = self._producer.flush(timeout_s)
        if remaining > 0:
            self._logger.warning("Kafka flush timed out with %d undelivered messages", remaining)
            self._failed += remaining
        return self._delivered, self._failed
