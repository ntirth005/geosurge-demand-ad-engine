"""Airflow 3.4 TaskFlow DAG: Hourly Medallion Silver/Gold Merge, 24h Scoring & Trigger Evaluation."""

from __future__ import annotations

import logging
import os
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import dag, task

logger = logging.getLogger("geosurge.dags.hourly_medallion_and_score")

SPARK_RUNNER_IMAGE = os.getenv("SPARK_RUNNER_IMAGE", "geosurge-spark-runner:latest")
DOCKER_NETWORK = os.getenv("DOCKER_NETWORK", "geosurge-net")
BRONZE_FRESHNESS_MAX_AGE_MINUTES = int(os.getenv("BRONZE_FRESHNESS_MAX_AGE_MINUTES", "65"))


def _spark_env() -> dict[str, str]:
    """Build environment variables passed into ephemeral spark-runner containers."""
    return {
        "KAFKA_BOOTSTRAP_SERVERS": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        "ICEBERG_REST_URI": os.getenv("ICEBERG_REST_URI", "http://iceberg-rest:8181"),
        "S3_ENDPOINT": os.getenv("S3_ENDPOINT", "http://seaweedfs-s3:8333"),
        "S3_BUCKET": os.getenv("S3_BUCKET", "geosurge-warehouse"),
        "AWS_REGION": os.getenv("AWS_REGION", "us-east-1"),
        "AWS_ACCESS_KEY_ID": os.getenv("AWS_ACCESS_KEY_ID", "geosurge_admin"),
        "AWS_SECRET_ACCESS_KEY": os.getenv("AWS_SECRET_ACCESS_KEY", "geosurge_secret_key"),
        "CLICKHOUSE_HOST": os.getenv("CLICKHOUSE_HOST", "clickhouse"),
        "CLICKHOUSE_PORT": os.getenv("CLICKHOUSE_PORT", "8123"),
        "CLICKHOUSE_DB": os.getenv("CLICKHOUSE_DB", "geosurge_olap"),
        "CLICKHOUSE_USER": os.getenv("CLICKHOUSE_USER", "geosurge"),
        "CLICKHOUSE_PASSWORD": os.getenv("CLICKHOUSE_PASSWORD", "geosurge_dev"),
    }


@dag(
    dag_id="dag_hourly_medallion_and_score",
    description="Hourly incremental Bronze->Silver->Gold Iceberg MERGE, 24h LightGBM+SHAP scoring, and engine trigger evaluation.",
    schedule="5 * * * *",
    start_date=datetime(2026, 11, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "geosurge-ml",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["geosurge", "lakehouse", "forecasting"],
)
def hourly_medallion_and_score() -> None:
    """Hourly pipeline: freshness check -> Spark Medallion MERGE -> 24h scoring -> engine trigger."""

    @task()
    def check_bronze_freshness(**context: Any) -> dict[str, Any]:
        """Verify Iceberg `bronze.weather_raw` is reachable and check latest `ingested_at_utc`."""
        from pyiceberg.exceptions import NoSuchTableError

        from forecasting.features import (
            BRONZE_WEATHER_TABLE,
            get_storage_and_olap_config,
            load_iceberg_catalog,
        )

        dag_run = context.get("dag_run")
        run_type = getattr(dag_run, "run_type", "manual")
        strict_freshness = os.getenv("BRONZE_FRESHNESS_STRICT", "false").lower() == "true"

        cfg = get_storage_and_olap_config()
        catalog = load_iceberg_catalog(cfg)
        try:
            table = catalog.load_table(BRONZE_WEATHER_TABLE)
        except NoSuchTableError as exc:
            if strict_freshness and run_type == "scheduled":
                raise RuntimeError(
                    "Iceberg bronze.weather_raw does not exist yet; run ingestion or backfill first."
                ) from exc
            logger.warning("Iceberg bronze.weather_raw does not exist yet; continuing so Silver/Gold merge initializes schema.")
            return {"bronze_weather_rows": 0, "status": "table_uninitialized"}

        arrow_tbl = table.scan(selected_fields=("ingested_at_utc",)).to_arrow()
        row_count = int(arrow_tbl.num_rows)

        if row_count == 0:
            if strict_freshness and run_type == "scheduled":
                raise RuntimeError("Iceberg bronze.weather_raw has 0 rows; run ingestion or backfill first.")
            logger.warning("Iceberg bronze.weather_raw has 0 rows; continuing.")
            return {"bronze_weather_rows": 0, "status": "empty"}

        col = arrow_tbl.column("ingested_at_utc").to_pylist()
        latest_ts = max(ts for ts in col if ts is not None)
        if latest_ts.tzinfo is None:
            latest_ts = latest_ts.replace(tzinfo=UTC)
        else:
            latest_ts = latest_ts.astimezone(UTC)

        age_minutes = (datetime.now(UTC) - latest_ts).total_seconds() / 60.0

        if age_minutes > BRONZE_FRESHNESS_MAX_AGE_MINUTES:
            msg = (
                f"bronze.weather_raw latest ingested_at_utc={latest_ts.isoformat()} "
                f"is {age_minutes:.1f}m old (> {BRONZE_FRESHNESS_MAX_AGE_MINUTES}m)."
            )
            if strict_freshness and run_type == "scheduled":
                raise RuntimeError(msg)
            logger.warning("%s Continuing because strict_freshness=%s, run_type=%s.", msg, strict_freshness, run_type)

        summary = {
            "bronze_weather_rows": row_count,
            "latest_ingested_at_utc": latest_ts.isoformat(),
            "age_minutes": round(age_minutes, 2),
        }
        logger.info("Bronze freshness check passed: %s", summary)
        return summary

    run_silver_gold_merge = DockerOperator(
        task_id="run_silver_gold_merge",
        image=SPARK_RUNNER_IMAGE,
        api_version="auto",
        auto_remove="success",
        docker_url=os.getenv("DOCKER_HOST", "unix://var/run/docker.sock"),
        network_mode=DOCKER_NETWORK,
        mount_tmp_dir=False,
        environment=_spark_env(),
        command=[
            "/opt/spark/bin/spark-submit",
            "--master",
            "local[2]",
            "--driver-memory",
            "1536m",
            "--conf",
            "spark.sql.shuffle.partitions=6",
            "/app/lakehouse/batch_medallion_silver_gold.py",
            "--lookback-hours",
            "6",
        ],
    )

    @task()
    def score_next_24h_horizon(_merge_result: Any = None) -> dict[str, Any]:
        """Execute 24-hour counterfactual LightGBM + SHAP + Cold-Start scoring locally in Airflow."""
        from forecasting.score import run_scoring

        summary = run_scoring(horizon_hours=24, dry_run=False)
        logger.info("24h horizon scoring complete: %s", summary)
        return summary

    @task()
    def notify_trigger_engine(score_summary: dict[str, Any]) -> dict[str, Any]:
        """Notify FastAPI trigger engine via `POST /internal/evaluate-now` after ClickHouse sync."""
        engine_url = os.getenv("ENGINE_URL", "http://engine:8000").rstrip("/")
        internal_token = os.getenv("INTERNAL_SERVICE_TOKEN", "dev-internal-token-change-me")
        endpoint = f"{engine_url}/internal/evaluate-now"

        try:
            with httpx.Client(timeout=15.0) as client:
                response = client.post(
                    endpoint,
                    headers={"X-Internal-Token": internal_token},
                    json={"source": "dag_hourly_medallion_and_score", "scored_rows": score_summary.get("scored_rows", 0)},
                )
            response.raise_for_status()
            payload = response.json()
            logger.info("Trigger engine evaluation succeeded: %s", payload)
            return {"status": "evaluated", "engine_response": payload}
        except httpx.ConnectError as exc:
            logger.warning("Trigger engine %s unreachable (%s); skipping evaluate-now hook.", endpoint, exc)
            return {"status": "skipped_engine_offline", "endpoint": endpoint}

    freshness = check_bronze_freshness()
    freshness >> run_silver_gold_merge
    scored = score_next_24h_horizon(run_silver_gold_merge.output)
    notify_trigger_engine(scored)


hourly_medallion_and_score()
