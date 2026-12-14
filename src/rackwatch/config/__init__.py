"""Configuration: pipeline behaviour in YAML, deployment details in environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from functools import lru_cache
from importlib import resources
from pathlib import Path
from typing import Any

import yaml


def _env(name: str, default: str) -> str:
    value = os.environ.get(name)
    return value if value not in (None, "") else default


@lru_cache(maxsize=4)
def load_pipeline_config(path: str | None = None) -> dict[str, Any]:
    """Load pipeline settings from ``RACKWATCH_CONFIG`` or the packaged ``defaults.yaml``."""
    explicit = path or os.environ.get("RACKWATCH_CONFIG")
    if explicit:
        text = Path(explicit).read_text(encoding="utf-8")
    else:
        text = resources.files("rackwatch.config").joinpath("defaults.yaml").read_text("utf-8")
    return yaml.safe_load(text)


@dataclass(frozen=True)
class Settings:
    """Deployment settings read from environment variables."""

    # Object storage (the data lake). MinIO locally; any S3-compatible endpoint works.
    s3_endpoint: str = field(default_factory=lambda: _env("S3_ENDPOINT", "http://localhost:9000"))
    s3_access_key: str = field(default_factory=lambda: _env("S3_ACCESS_KEY", "rackwatch"))
    s3_secret_key: str = field(
        default_factory=lambda: _env("S3_SECRET_KEY", "rackwatch-secret-key")
    )
    lake_bucket: str = field(default_factory=lambda: _env("LAKE_BUCKET", "rackwatch"))
    # Set LAKE_ROOT to a local path (e.g. in tests) to use the local file system instead of S3.
    lake_root_override: str = field(default_factory=lambda: _env("LAKE_ROOT", ""))

    # Warehouse (Postgres)
    wh_host: str = field(default_factory=lambda: _env("WAREHOUSE_HOST", "localhost"))
    wh_port: int = field(default_factory=lambda: int(_env("WAREHOUSE_PORT", "5432")))
    wh_db: str = field(default_factory=lambda: _env("WAREHOUSE_DB", "warehouse"))
    wh_user: str = field(default_factory=lambda: _env("WAREHOUSE_USER", "rackwatch"))
    wh_password: str = field(default_factory=lambda: _env("WAREHOUSE_PASSWORD", "rackwatch"))

    trino_host: str = field(default_factory=lambda: _env("TRINO_HOST", "localhost"))
    trino_port: int = field(default_factory=lambda: int(_env("TRINO_PORT", "8080")))

    spark_master: str = field(default_factory=lambda: _env("SPARK_MASTER", "local[*]"))
    spark_driver_memory: str = field(default_factory=lambda: _env("SPARK_DRIVER_MEMORY", "2g"))

    # Local folder with the downloaded Backblaze daily CSVs.
    downloads_dir: str = field(default_factory=lambda: _env("DOWNLOADS_DIR", "./data/downloads"))
    alert_webhook_url: str = field(default_factory=lambda: _env("ALERT_WEBHOOK_URL", ""))

    @property
    def lake_root(self) -> str:
        """Root URI of the data lake (``s3a://bucket`` for Spark, or a local path)."""
        if self.lake_root_override:
            return str(Path(self.lake_root_override).resolve())
        return f"s3a://{self.lake_bucket}"

    @property
    def wh_jdbc_url(self) -> str:
        """JDBC URL with batched-insert rewriting, which makes Spark's JDBC writes much faster."""
        return (
            f"jdbc:postgresql://{self.wh_host}:{self.wh_port}/{self.wh_db}"
            "?reWriteBatchedInserts=true"
        )

    @property
    def wh_dsn(self) -> str:
        """libpq connection string for psycopg."""
        return (
            f"host={self.wh_host} port={self.wh_port} dbname={self.wh_db} "
            f"user={self.wh_user} password={self.wh_password}"
        )


def get_settings() -> Settings:
    """Return settings for the current environment."""
    return Settings()
