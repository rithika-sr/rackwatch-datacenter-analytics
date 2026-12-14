"""SparkSession factory: local mode, with s3a pointed at the S3-compatible data lake."""

from __future__ import annotations

import logging

from pyspark.sql import SparkSession

from rackwatch.config import Settings, get_settings

log = logging.getLogger(__name__)


def build_spark(app_name: str, settings: Settings | None = None) -> SparkSession:
    """Create (or reuse) a SparkSession.

    The runtime image ships the hadoop-aws and Postgres JDBC jars, so the session can read
    and write ``s3a://`` paths and load the warehouse. When ``LAKE_ROOT`` is a local path
    (tests), no S3 settings are needed.
    """
    s = settings or get_settings()
    builder = (
        SparkSession.builder.appName(app_name)
        .master(s.spark_master)
        .config("spark.driver.memory", s.spark_driver_memory)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.parquet.compression.codec", "zstd")
    )
    if not s.lake_root_override:
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", s.s3_endpoint)
            .config("spark.hadoop.fs.s3a.access.key", s.s3_access_key)
            .config("spark.hadoop.fs.s3a.secret.key", s.s3_secret_key)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
            # Write task output straight to the destination: S3 has no cheap rename, and
            # each job overwrites whole partitions so partial output is simply replaced.
            .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    log.info("spark session %s ready (lake=%s)", app_name, s.lake_root)
    return spark
