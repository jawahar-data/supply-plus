"""Offline unit tests for Phase 8 storage abstraction, object keys, and AWS policy templates."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from processing.storage import StorageConfig

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_storage_config_object_key_and_backends(tmp_path: Path) -> None:
    minio = StorageConfig.from_env(
        {
            "STORAGE_BACKEND": "minio",
            "DATA_ROOT": str(tmp_path),
            "S3_BUCKET": "supplypulse-local",
            "S3_PREFIX": "supplypulse",
            "S3_ENDPOINT_URL": "http://minio:9000",
        }
    )
    assert minio.object_key("bronze", "raw_events", "ingest_date=2026-12-24/part.parquet") == (
        "supplypulse/bronze/raw_events/ingest_date=2026-12-24/part.parquet"
    )
    assert minio.dataset_uri("silver", "shipment_events") == (
        "s3a://supplypulse-local/supplypulse/silver/shipment_events"
    )
    conf = minio.spark_hadoop_conf()
    assert conf["spark.hadoop.fs.s3a.path.style.access"] == "true"
    assert conf["spark.hadoop.fs.s3a.endpoint"] == "http://minio:9000"

    aws = StorageConfig.from_env(
        {
            "STORAGE_BACKEND": "s3",
            "S3_BUCKET": "prod-bucket",
            "S3_PREFIX": "supplypulse",
            "AWS_REGION": "ap-south-1",
        }
    )
    assert aws.spark_hadoop_conf()["spark.hadoop.fs.s3a.path.style.access"] == "false"
    assert "spark.hadoop.fs.s3a.endpoint" not in aws.spark_hadoop_conf()

    with pytest.raises(ValueError):
        StorageConfig.from_env({"STORAGE_BACKEND": "minio"})


def test_aws_iam_and_lifecycle_templates_are_valid_and_least_privilege() -> None:
    iam_path = REPO_ROOT / "infra" / "aws" / "iam-least-privilege-policy.json"
    lifecycle_path = REPO_ROOT / "infra" / "aws" / "s3-lifecycle-policy.json"

    iam = json.loads(iam_path.read_text(encoding="utf-8"))
    assert iam["Version"] == "2012-10-17"
    all_actions = [a for stmt in iam["Statement"] for a in stmt["Action"]]
    assert "s3:*" not in all_actions
    assert "s3:DeleteBucket" not in all_actions
    assert "s3:DeleteObject" not in all_actions
    assert "s3:PutObject" in all_actions and "s3:GetObject" in all_actions

    lifecycle = json.loads(lifecycle_path.read_text(encoding="utf-8"))
    assert len(lifecycle["Rules"]) >= 2
    for rule in lifecycle["Rules"]:
        assert rule["Status"] == "Enabled"
        assert "AbortIncompleteMultipartUpload" in rule
