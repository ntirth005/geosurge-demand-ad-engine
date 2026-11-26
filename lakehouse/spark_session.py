"""Shared PySpark 4.1.4 + Apache Iceberg 1.12.0 + SeaweedFS S3 SparkSession builder."""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any

logger = logging.getLogger("geosurge.lakehouse.spark")

DEFAULT_ICEBERG_DDL_PATH = Path(__file__).resolve().parent.parent / "infra" / "iceberg" / "init_tables.sql"

ICEBERG_PACKAGES = ",".join(
    [
        "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0",
        "org.apache.iceberg:iceberg-aws-bundle:1.12.0",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4",
        "org.apache.hadoop:hadoop-aws:3.4.1",
    ]
)


def build_spark_session(app_name: str, extra_configs: dict[str, str] | None = None) -> Any:
    """Create a SparkSession configured for Iceberg REST (`geosurge_lake`) and SeaweedFS S3."""
    from pyspark.sql import SparkSession

    iceberg_uri = os.getenv("ICEBERG_REST_URI", "http://iceberg-rest:8181")
    s3_endpoint = os.getenv("S3_ENDPOINT", "http://seaweedfs-s3:8333")
    s3_bucket = os.getenv("S3_BUCKET", "geosurge-warehouse")
    aws_region = os.getenv("AWS_REGION", "us-east-1")
    aws_access_key = os.getenv("AWS_ACCESS_KEY_ID", "geosurge_admin")
    aws_secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "geosurge_secret_key")

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.geosurge_lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.geosurge_lake.type", "rest")
        .config("spark.sql.catalog.geosurge_lake.uri", iceberg_uri)
        .config("spark.sql.catalog.geosurge_lake.warehouse", f"s3://{s3_bucket}/")
        .config("spark.sql.catalog.geosurge_lake.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.geosurge_lake.s3.endpoint", s3_endpoint)
        .config("spark.sql.catalog.geosurge_lake.s3.region", aws_region)
        .config("spark.sql.catalog.geosurge_lake.s3.access-key-id", aws_access_key)
        .config("spark.sql.catalog.geosurge_lake.s3.secret-access-key", aws_secret_key)
        .config("spark.sql.catalog.geosurge_lake.s3.path-style-access", "true")
        .config("spark.sql.catalog.geosurge_lake.s3.chunked-encoding-enabled", "false")
        .config("spark.sql.catalog.geosurge_lake.s3.checksum-enabled", "false")
        # Hadoop S3A config so Structured Streaming checkpoints work directly on s3://geosurge-warehouse/
        .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", s3_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", aws_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", aws_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.endpoint.region", aws_region)
        .config("spark.sql.session.timeZone", "UTC")
    )

    if extra_configs:
        for key, value in extra_configs.items():
            builder = builder.config(key, value)

    return builder.getOrCreate()


def split_sql_statements(sql_text: str) -> list[str]:
    """Split a multi-statement SQL file cleanly while stripping `--` line comments."""
    cleaned_lines = [
        line for line in sql_text.splitlines() if not line.lstrip().startswith("--")
    ]
    raw_sql = "\n".join(cleaned_lines)
    return [stmt.strip() for stmt in raw_sql.split(";") if stmt.strip()]


def init_iceberg_tables(spark: Any, ddl_path: Path = DEFAULT_ICEBERG_DDL_PATH) -> int:
    """Execute `infra/iceberg/init_tables.sql` idempotently against `geosurge_lake`."""
    sql_text = ddl_path.read_text(encoding="utf-8")
    statements = split_sql_statements(sql_text)
    for stmt in statements:
        spark.sql(stmt)
    logger.info("Initialized %d Iceberg namespaces/tables from %s", len(statements), ddl_path)
    return len(statements)
