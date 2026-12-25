"""Storage URI abstraction compatible with local Parquet, MinIO, and AWS S3.

Switch backend strictly via environment variables without changing transformation logic:
  STORAGE_BACKEND=local  -> file://<DATA_ROOT>/<layer>/<dataset>
  STORAGE_BACKEND=minio  -> s3a://<S3_BUCKET>/<S3_PREFIX>/<layer>/<dataset>
  STORAGE_BACKEND=s3     -> s3a://<S3_BUCKET>/<S3_PREFIX>/<layer>/<dataset>

Credentials are never stored in source code:
  - MinIO / local S3 testing reads AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY from env.
  - AWS S3 uses boto3's DefaultAWSCredentialsProviderChain (env vars, profile, or IAM role).
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

VALID_BACKENDS = ("local", "minio", "s3")
VALID_LAYERS = ("bronze", "silver", "gold", "checkpoints", "_manifests")


@dataclass(frozen=True)
class StorageConfig:
    backend: str = "local"
    local_root: Path = Path("/opt/supplypulse/data")
    s3_bucket: str = ""
    s3_prefix: str = "supplypulse"
    s3_endpoint_url: str = ""
    s3_region: str = "ap-south-1"

    def __post_init__(self) -> None:
        if self.backend not in VALID_BACKENDS:
            raise ValueError(
                f"Unsupported STORAGE_BACKEND='{self.backend}'. Expected one of {VALID_BACKENDS}."
            )
        if self.backend in {"minio", "s3"} and not self.s3_bucket.strip():
            raise ValueError(f"S3_BUCKET must be set when STORAGE_BACKEND='{self.backend}'.")

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "StorageConfig":
        source = os.environ if env is None else env
        backend = source.get("STORAGE_BACKEND", "local").strip().lower()
        local_root = Path(source.get("DATA_ROOT", "/opt/supplypulse/data")).resolve()
        return cls(
            backend=backend,
            local_root=local_root,
            s3_bucket=source.get("S3_BUCKET", "").strip(),
            s3_prefix=source.get("S3_PREFIX", "supplypulse").strip("/"),
            s3_endpoint_url=source.get("S3_ENDPOINT_URL", "").strip(),
            s3_region=source.get("AWS_REGION", "ap-south-1").strip(),
        )

    def object_key(self, *parts: str) -> str:
        """Build a clean slash-normalized S3/MinIO object key under s3_prefix."""
        clean_parts = [p.strip("/") for p in parts if p and p.strip("/")]
        if self.s3_prefix:
            clean_parts.insert(0, self.s3_prefix)
        return "/".join(clean_parts)

    def dataset_uri(self, layer: str, dataset: str) -> str:
        if layer not in VALID_LAYERS:
            raise ValueError(f"Unsupported layer '{layer}'. Expected one of {VALID_LAYERS}.")
        clean_dataset = dataset.strip("/")
        if self.backend == "local":
            return (self.local_root / layer / clean_dataset).as_uri()
        key = self.object_key(layer, clean_dataset)
        return f"s3a://{self.s3_bucket}/{key}"

    def local_dataset_path(self, layer: str, dataset: str) -> Path:
        return self.local_root / layer / dataset.strip("/")

    def checkpoint_uri(self, job_name: str) -> str:
        return (self.local_root / "checkpoints" / job_name.strip("/")).as_uri()

    def create_s3_client(self, *, timeout_s: int = 10, max_attempts: int = 3) -> Any:
        """Create a configured boto3 S3 client for MinIO or AWS S3 using env/IAM credentials."""
        if self.backend == "local":
            raise RuntimeError("create_s3_client() requires STORAGE_BACKEND='minio' or 's3'.")
        import boto3
        from botocore.config import Config

        cfg = Config(
            region_name=self.s3_region,
            connect_timeout=timeout_s,
            read_timeout=timeout_s,
            retries={"max_attempts": max_attempts, "mode": "standard"},
            s3={"addressing_style": "path" if self.backend == "minio" else "auto"},
        )
        kwargs: dict[str, Any] = {"config": cfg}
        if self.s3_endpoint_url:
            kwargs["endpoint_url"] = self.s3_endpoint_url
        # Fresh Session ensures updated env credentials / IAM rotations are always honored.
        return boto3.Session().client("s3", **kwargs)

    def spark_hadoop_conf(self) -> dict[str, str]:
        """Return Hadoop S3A configs needed when running against MinIO or AWS S3."""
        if self.backend == "local":
            return {}
        conf = {
            "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
            "spark.hadoop.fs.s3a.path.style.access": "true" if self.backend == "minio" else "false",
            "spark.hadoop.fs.s3a.aws.credentials.provider": (
                "com.amazonaws.auth.DefaultAWSCredentialsProviderChain"
            ),
        }
        if self.s3_endpoint_url:
            conf["spark.hadoop.fs.s3a.endpoint"] = self.s3_endpoint_url
        return conf
