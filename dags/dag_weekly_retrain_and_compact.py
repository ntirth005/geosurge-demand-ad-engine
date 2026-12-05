"""Airflow 3.4 TaskFlow DAG: Weekly Iceberg Compaction, LightGBM Retraining & Champion-Challenger Gate."""

from __future__ import annotations

import json
import logging
import os
from datetime import UTC, datetime, timedelta
from typing import Any

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import dag, task

logger = logging.getLogger("geosurge.dags.weekly_retrain_and_compact")

SPARK_RUNNER_IMAGE = os.getenv("SPARK_RUNNER_IMAGE", "geosurge-spark-runner:latest")
DOCKER_NETWORK = os.getenv("DOCKER_NETWORK", "geosurge-net")

MAX_PROMOTION_WAPE_PCT = 12.0
MIN_PROMOTION_PRECISION_AT_10 = 0.80

COMPACTION_SCRIPT = r"""
from datetime import datetime, timedelta, timezone
from lakehouse.spark_session import build_spark_session

spark = build_spark_session("GeoSurge-Weekly-Iceberg-Compaction")
cutoff = (datetime.now(timezone.utc) - timedelta(days=7)).strftime("%Y-%m-%d %H:%M:%S")
tables = [
    "bronze.weather_raw",
    "bronze.events_raw",
    "bronze.pos_orders",
    "silver.spatiotemporal_hourly",
    "gold.hourly_demand_features",
    "gold.demand_predictions",
]
try:
    for tbl in tables:
        spark.sql(f"CALL geosurge_lake.system.rewrite_data_files(table => '{tbl}')")
        spark.sql(
            f"CALL geosurge_lake.system.expire_snapshots(table => '{tbl}', "
            f"older_than => TIMESTAMP '{cutoff}', retain_last => 5)"
        )
finally:
    spark.stop()
"""


def _spark_env() -> dict[str, str]:
    return {
        "ICEBERG_REST_URI": os.getenv("ICEBERG_REST_URI", "http://iceberg-rest:8181"),
        "S3_ENDPOINT": os.getenv("S3_ENDPOINT", "http://seaweedfs-s3:8333"),
        "S3_BUCKET": os.getenv("S3_BUCKET", "geosurge-warehouse"),
        "AWS_REGION": os.getenv("AWS_REGION", "us-east-1"),
        "AWS_ACCESS_KEY_ID": os.getenv("AWS_ACCESS_KEY_ID", "geosurge_admin"),
        "AWS_SECRET_ACCESS_KEY": os.getenv("AWS_SECRET_ACCESS_KEY", "geosurge_secret_key"),
    }


def _load_current_champion_metadata(cfg: dict[str, Any]) -> dict[str, Any] | None:
    """Load currently active champion `metadata.json` from local cache or SeaweedFS S3."""
    from forecasting.features import MODEL_DIR, get_s3_filesystem

    local_meta = MODEL_DIR / "metadata.json"
    if local_meta.exists():
        return json.loads(local_meta.read_text(encoding="utf-8"))

    bucket = cfg["s3_bucket"]
    fs = get_s3_filesystem(cfg)
    remote_meta = f"{bucket}/models/metadata.json"
    if fs.exists(remote_meta):
        with fs.open(remote_meta, "rb") as f_in:
            return json.loads(f_in.read().decode("utf-8"))
    return None


@dag(
    dag_id="dag_weekly_retrain_and_compact",
    description="Weekly Iceberg compaction + snapshot expiration, LightGBM challenger retrain, and champion-challenger promotion gate.",
    schedule="0 21 * * 6",
    start_date=datetime(2026, 11, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "geosurge-ml",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["geosurge", "lakehouse", "retrain"],
)
def weekly_retrain_and_compact() -> None:
    """Weekly maintenance: compact Iceberg files -> train candidate -> promote only if better."""

    compact_iceberg_tables = DockerOperator(
        task_id="compact_iceberg_tables",
        image=SPARK_RUNNER_IMAGE,
        api_version="auto",
        auto_remove="success",
        docker_url=os.getenv("DOCKER_HOST", "unix://var/run/docker.sock"),
        network_mode=DOCKER_NETWORK,
        mount_tmp_dir=False,
        environment=_spark_env(),
        command=[
            "bash",
            "-lc",
            f"cat <<'PY' > /tmp/compact_iceberg.py\n{COMPACTION_SCRIPT}\nPY\n"
            "/opt/spark/bin/spark-submit --master local[2] --driver-memory 1536m /tmp/compact_iceberg.py",
        ],
    )

    @task()
    def retrain_lightgbm_candidate(_compaction_result: Any = None) -> dict[str, Any]:
        """Train a candidate LightGBM model on trailing 90 days without overwriting active `latest.json`."""
        import joblib

        from forecasting.features import (
            MODEL_DIR,
            get_s3_filesystem,
            get_storage_and_olap_config,
            load_gold_training_frame,
        )
        from forecasting.train import train_and_evaluate

        cfg = get_storage_and_olap_config()
        df = load_gold_training_frame(cfg)
        candidate_version = f"cand_{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}"
        bundle, metadata = train_and_evaluate(df, model_version=candidate_version)

        candidates_dir = MODEL_DIR / "candidates"
        candidates_dir.mkdir(parents=True, exist_ok=True)
        cand_joblib = candidates_dir / f"lgbm_demand_{candidate_version}.joblib"
        cand_meta = candidates_dir / f"metadata_{candidate_version}.json"
        joblib.dump(bundle, cand_joblib, compress=3)
        cand_meta.write_text(json.dumps(metadata, indent=2), encoding="utf-8")

        bucket = cfg["s3_bucket"]
        fs = get_s3_filesystem(cfg)
        with fs.open(f"{bucket}/models/candidates/lgbm_demand_{candidate_version}.joblib", "wb") as f_out:
            f_out.write(cand_joblib.read_bytes())
        with fs.open(f"{bucket}/models/candidates/metadata_{candidate_version}.json", "wb") as f_out:
            f_out.write(cand_meta.read_bytes())

        logger.info(
            "Trained candidate %s: WAPE=%.2f%%, Precision@10%%=%.4f",
            candidate_version,
            metadata["metrics"]["lgbm_wape_pct"],
            metadata["metrics"]["lgbm_precision_at_top_10pct"],
        )
        return {
            "candidate_version": candidate_version,
            "candidate_joblib_path": str(cand_joblib),
            "candidate_metadata": metadata,
        }

    @task()
    def champion_challenger_gate(candidate_info: dict[str, Any]) -> dict[str, Any]:
        """Promote candidate to `latest.json` ONLY if WAPE <= champion (and <12%) and P@10% >= 0.80."""
        import joblib

        from forecasting.features import get_storage_and_olap_config
        from forecasting.train import save_model_artifacts

        cfg = get_storage_and_olap_config()
        cand_meta = candidate_info["candidate_metadata"]
        cand_metrics = cand_meta["metrics"]
        cand_wape = float(cand_metrics["lgbm_wape_pct"])
        cand_p10 = float(cand_metrics["lgbm_precision_at_top_10pct"])

        champion_meta = _load_current_champion_metadata(cfg)
        champion_wape = (
            float(champion_meta["metrics"]["lgbm_wape_pct"])
            if champion_meta and "metrics" in champion_meta
            else None
        )

        beats_champion = champion_wape is None or cand_wape <= champion_wape
        meets_quality = cand_wape < MAX_PROMOTION_WAPE_PCT and cand_p10 >= MIN_PROMOTION_PRECISION_AT_10

        if not (beats_champion and meets_quality):
            decision = {
                "promoted": False,
                "candidate_version": candidate_info["candidate_version"],
                "candidate_wape_pct": cand_wape,
                "candidate_precision_at_10pct": cand_p10,
                "champion_wape_pct": champion_wape,
                "reason": "Challenger failed promotion thresholds or did not beat champion WAPE.",
            }
            logger.warning("Champion-challenger gate REJECTED promotion: %s", decision)
            return decision

        bundle = joblib.load(candidate_info["candidate_joblib_path"])
        promoted_version = f"v{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}"
        bundle["model_version"] = promoted_version
        cand_meta["model_version"] = promoted_version
        paths = save_model_artifacts(bundle, cand_meta, upload_s3=True, config=cfg)

        decision = {
            "promoted": True,
            "promoted_version": promoted_version,
            "candidate_wape_pct": cand_wape,
            "candidate_precision_at_10pct": cand_p10,
            "previous_champion_wape_pct": champion_wape,
            "artifacts": paths,
        }
        logger.info("Champion-challenger gate PROMOTED %s: %s", promoted_version, decision)
        return decision

    cand = retrain_lightgbm_candidate(compact_iceberg_tables.output)
    champion_challenger_gate(cand)


weekly_retrain_and_compact()
