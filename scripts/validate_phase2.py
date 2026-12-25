"""Validate Phase 2 Kafka topics: expected counts, data_origin provenance, UTC & v1 schemas.

Uses direct TopicPartition assignment and watermark offsets instead of consumer-group
rebalancing so read-only validation is instant and deterministic even on a cold broker.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter

from confluent_kafka import Consumer, TopicPartition
from jsonschema import ValidationError

from ingestion.common import SchemaRegistry, TOPIC_SCHEMA_MAP, load_hubs, load_master_seed

DATA_TOPICS = [t for t in TOPIC_SCHEMA_MAP if t != "dlq.events"]


def default_expected_min_counts(min_shipments: int = 24) -> dict[str, int]:
    """Derive minimum expected event counts per topic from hubs & master seed."""
    hub_count = len(load_hubs())
    seed = load_master_seed()
    return {
        "weather.observations": hub_count,
        "weather.alerts": 0,  # real_derived alerts may legitimately be 0 in calm weather
        "shipments.events": min_shipments,
        "inventory.snapshots": len(seed["warehouses"]) * len(seed["products"]),
        "suppliers.events": len(seed["suppliers"]),
        "warehouse.events": len(seed["warehouses"]),
    }


def inspect_topics(
    bootstrap_servers: str,
    poll_timeout_s: float = 1.0,
    min_shipments: int = 24,
    allow_invalid: bool = False,
) -> int:
    registry = SchemaRegistry()
    expected = default_expected_min_counts(min_shipments=min_shipments)
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": "supplypulse-phase2-validator-readonly",
            "enable.auto.commit": False,
        }
    )

    counts: Counter[str] = Counter()
    valid_counts: Counter[str] = Counter()
    origins: dict[str, Counter[str]] = {t: Counter() for t in DATA_TOPICS}
    invalid: Counter[str] = Counter()

    try:
        metadata = consumer.list_topics(timeout=10.0)
        for topic in DATA_TOPICS:
            topic_meta = metadata.topics.get(topic)
            if topic_meta is None:
                print(f"[WARN] Topic not found on broker: {topic}", file=sys.stderr)
                continue

            for pid in sorted(topic_meta.partitions.keys()):
                tp = TopicPartition(topic, pid)
                low, high = consumer.get_watermark_offsets(tp, timeout=10.0)
                if high <= low:
                    continue

                consumer.assign([TopicPartition(topic, pid, low)])
                target_count = high - low
                read_count = 0
                empty_polls = 0

                while read_count < target_count and empty_polls < 5:
                    msg = consumer.poll(poll_timeout_s)
                    if msg is None:
                        empty_polls += 1
                        continue
                    if msg.error():
                        print(f"[WARN] Consumer error on {topic}[{pid}]: {msg.error()}", file=sys.stderr)
                        continue

                    empty_polls = 0
                    read_count += 1
                    counts[topic] += 1
                    raw = msg.value().decode("utf-8", errors="replace")
                    try:
                        payload = json.loads(raw)
                        registry.validate(topic, payload)
                        valid_counts[topic] += 1
                        origins[topic][payload.get("data_origin", "missing")] += 1
                    except (json.JSONDecodeError, ValidationError):
                        invalid[topic] += 1
    finally:
        consumer.close()

    print("=== Phase 2 Kafka Topic Validation ===")
    print(f"{'Topic':<24} {'Total':>6} {'Valid':>6} {'MinExp':>7} {'Invalid':>8}  data_origin breakdown")
    print("-" * 88)
    failures: list[str] = []
    for topic in DATA_TOPICS:
        total = counts[topic]
        valid = valid_counts[topic]
        bad = invalid[topic]
        min_exp = expected[topic]
        origin_str = ", ".join(f"{k}={v}" for k, v in sorted(origins[topic].items())) or "-"
        print(f"{topic:<24} {total:>6} {valid:>6} {min_exp:>7} {bad:>8}  {origin_str}")
        if valid < min_exp:
            failures.append(f"{topic}: valid={valid} < expected_min={min_exp}")

    if failures:
        print(f"\n[FAIL] Below expected valid event counts: {failures}", file=sys.stderr)
        return 1

    total_invalid = sum(invalid.values())
    if total_invalid > 0:
        msg = f"Found {total_invalid} contract-invalid message(s) (expected only if DLQ injection was run)."
        if allow_invalid:
            print(f"\n[WARN] {msg}")
        else:
            print(f"\n[FAIL] {msg}", file=sys.stderr)
            return 1
    else:
        print("\n[PASS] All topics meet expected event counts, strict v1 JSON Schemas, UTC & provenance rules.")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap-servers", default="localhost:29092")
    parser.add_argument("--min-shipments", type=int, default=24)
    parser.add_argument(
        "--allow-invalid",
        action="store_true",
        help="Warn instead of failing when intentionally injected invalid payloads exist.",
    )
    args = parser.parse_args()
    return inspect_topics(
        args.bootstrap_servers,
        min_shipments=args.min_shipments,
        allow_invalid=args.allow_invalid,
    )


if __name__ == "__main__":
    raise SystemExit(main())
