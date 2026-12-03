"""Counterfactual LightGBM demand trainer with chronological evaluation and S3/local artifact persistence."""

from __future__ import annotations

import argparse
import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import joblib
import lightgbm as lgb
import numpy as np
import pandas as pd

from forecasting.features import (
    CATEGORICAL_COLUMNS,
    FEATURE_COLUMNS,
    FEATURE_SCHEMA_HASH,
    MODEL_DIR,
    build_category_maps,
    build_counterfactual_neutral_frame,
    compute_city_neutral_medians,
    get_s3_filesystem,
    get_storage_and_olap_config,
    load_gold_training_frame,
    prepare_model_matrix,
)
from shared.causal_demand import compute_demand_factors, compute_spike_score

logger = logging.getLogger("geosurge.forecasting.train")

LGBM_PARAMS: dict[str, Any] = {
    "objective": "regression_l1",
    "metric": ["mae", "rmse"],
    "learning_rate": 0.05,
    "num_leaves": 31,
    "min_child_samples": 60,
    "reg_lambda": 10.0,
    "feature_fraction": 0.85,
    "bagging_fraction": 0.85,
    "bagging_freq": 1,
    "n_estimators": 800,
    "random_state": 42,
    "n_jobs": 2,
    "verbose": -1,
}


def compute_wape(y_true: np.ndarray, y_pred: np.ndarray) -> float:
    """Compute Weighted Absolute Percentage Error (%)."""
    denom = float(np.sum(np.abs(y_true)))
    if denom <= 0.0:
        return 0.0
    return float(np.sum(np.abs(y_true - y_pred)) / denom * 100.0)


def compute_rmse(y_true: np.ndarray, y_pred: np.ndarray) -> float:
    """Compute Root Mean Squared Error."""
    if len(y_true) == 0:
        return 0.0
    return float(np.sqrt(np.mean((y_true - y_pred) ** 2)))


def compute_precision_at_top_k(
    true_scores: np.ndarray,
    pred_scores: np.ndarray,
    top_fraction: float = 0.10,
) -> float:
    """Compute Precision@Top-K% surge identification accuracy."""
    n = len(true_scores)
    if n == 0:
        return 0.0
    k = max(1, int(round(n * top_fraction)))
    true_top = set(np.argsort(true_scores)[-k:].tolist())
    pred_top = set(np.argsort(pred_scores)[-k:].tolist())
    return float(len(true_top & pred_top) / k)


def split_chronological(
    df: pd.DataFrame,
    train_frac: float = 0.80,
    val_frac: float = 0.10,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Chronologically split by unique `hour_utc` (Train 80% / Val 10% / Holdout 10%)."""
    unique_hours = np.sort(pd.to_datetime(df["hour_utc"], utc=True).unique())
    n_hours = len(unique_hours)
    if n_hours < 10:
        raise ValueError(f"Need at least 10 unique hourly timestamps to split, got {n_hours}")

    train_end_idx = max(1, int(round(n_hours * train_frac)))
    val_end_idx = max(train_end_idx + 1, int(round(n_hours * (train_frac + val_frac))))
    val_end_idx = min(val_end_idx, n_hours - 1)

    train_hours = set(unique_hours[:train_end_idx])
    val_hours = set(unique_hours[train_end_idx:val_end_idx])
    test_hours = set(unique_hours[val_end_idx:])

    hours_series = pd.to_datetime(df["hour_utc"], utc=True)
    train_df = df[hours_series.isin(train_hours)].copy().reset_index(drop=True)
    val_df = df[hours_series.isin(val_hours)].copy().reset_index(drop=True)
    test_df = df[hours_series.isin(test_hours)].copy().reset_index(drop=True)
    return train_df, val_df, test_df


def _estimate_calendar_baseline(train_df: pd.DataFrame, target_df: pd.DataFrame, target_col: str) -> np.ndarray:
    """Estimate leak-free seasonal baseline E[organic_orders | pin_code, ist_hour, ist_dow] from Train only."""
    pin_hour_dow = (
        train_df.groupby(["pin_code", "ist_hour", "ist_dow"])[target_col]
        .median()
        .to_dict()
    )
    pin_hour = train_df.groupby(["pin_code", "ist_hour"])[target_col].median().to_dict()

    baselines = []
    for row in target_df[["pin_code", "ist_hour", "ist_dow", "baseline_hourly_orders"]].itertuples(index=False):
        val = pin_hour_dow.get((str(row.pin_code), int(row.ist_hour), int(row.ist_dow)))
        if val is None:
            val = pin_hour.get((str(row.pin_code), int(row.ist_hour)), float(row.baseline_hourly_orders))
        baselines.append(float(val))
    return np.asarray(baselines, dtype=np.float64)


def train_and_evaluate(
    df: pd.DataFrame,
    *,
    model_version: str | None = None,
    params_override: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Train LightGBM on Days 1-72, early-stop on 73-81, and benchmark holdout Days 82-90."""
    target_col = "organic_target_orders" if "organic_target_orders" in df.columns else "target_order_count"
    clean_df = df.dropna(subset=[target_col]).copy()
    train_df, val_df, test_df = split_chronological(clean_df)

    category_maps = build_category_maps(clean_df)
    city_neutral_medians = compute_city_neutral_medians(train_df)

    X_train = prepare_model_matrix(train_df, category_maps)
    y_train = train_df[target_col].to_numpy(dtype=np.float64)

    X_val = prepare_model_matrix(val_df, category_maps)
    y_val = val_df[target_col].to_numpy(dtype=np.float64)

    X_test = prepare_model_matrix(test_df, category_maps)
    y_test = test_df[target_col].to_numpy(dtype=np.float64)

    params = dict(LGBM_PARAMS)
    if params_override:
        params.update(params_override)

    model = lgb.LGBMRegressor(**params)
    model.fit(
        X_train,
        y_train,
        eval_set=[(X_val, y_val)],
        categorical_feature=list(CATEGORICAL_COLUMNS),
        callbacks=[lgb.early_stopping(stopping_rounds=50, verbose=False)],
    )

    y_pred_test = np.maximum(0.0, model.predict(X_test))

    test_neutral_df = build_counterfactual_neutral_frame(test_df, city_neutral_medians)
    X_test_neutral = prepare_model_matrix(test_neutral_df, category_maps)
    y_base_lgbm = np.maximum(0.0, model.predict(X_test_neutral))

    y_base_calendar = _estimate_calendar_baseline(train_df, test_df, target_col)
    model_exog_lift_pct = (y_pred_test - y_base_lgbm) / np.maximum(y_base_lgbm, 10.0) * 100.0
    model_spike_scores = np.asarray(
        [compute_spike_score(float(yh), float(yb))[1] for yh, yb in zip(y_pred_test, y_base_lgbm, strict=False)],
        dtype=np.float64,
    )

    # True underlying exogenous demand surge (filtering out single-hour Poisson variance)
    oracle_base = np.empty(len(test_df), dtype=np.float64)
    oracle_expected = np.empty(len(test_df), dtype=np.float64)
    for idx, row in enumerate(test_df.itertuples(index=False)):
        factors = compute_demand_factors(
            baseline_hourly_orders=float(row.baseline_hourly_orders),
            ts_utc=pd.Timestamp(row.hour_utc).to_pydatetime(),
            precip_mm=float(row.precip_mm),
            apparent_temp_c=float(row.apparent_temp_c),
            us_aqi=float(row.us_aqi),
            event_intensity=float(row.event_intensity),
            active_ad_multiplier=1.0,
        )
        oracle_base[idx] = factors.baseline_orders
        oracle_expected[idx] = factors.organic_expected_orders

    true_expected_lift_pct = (oracle_expected - oracle_base) / np.maximum(oracle_base, 10.0) * 100.0
    true_expected_spike_scores = np.asarray(
        [compute_spike_score(float(ye), float(yb))[1] for ye, yb in zip(oracle_expected, oracle_base, strict=False)],
        dtype=np.float64,
    )
    realized_exog_lift_pct = (y_test - y_base_calendar) / np.maximum(y_base_calendar, 10.0) * 100.0

    y_pred_naive = pd.to_numeric(test_df["orders_lag_168h"], errors="coerce").fillna(
        pd.Series(y_base_calendar, index=test_df.index)
    ).to_numpy(dtype=np.float64)
    naive_spike_scores = np.asarray(
        [compute_spike_score(float(yn), float(yb))[1] for yn, yb in zip(y_pred_naive, oracle_base, strict=False)],
        dtype=np.float64,
    )
    naive_exog_lift_pct = (y_pred_naive - y_base_calendar) / np.maximum(y_base_calendar, 10.0) * 100.0

    lgbm_wape = round(compute_wape(y_test, y_pred_test), 2)
    lgbm_rmse = round(compute_rmse(y_test, y_pred_test), 2)
    lgbm_p10 = round(compute_precision_at_top_k(true_expected_spike_scores, model_spike_scores, 0.10), 4)
    lgbm_p10_raw_lift = round(compute_precision_at_top_k(true_expected_lift_pct, model_exog_lift_pct, 0.10), 4)
    lgbm_p10_realized = round(compute_precision_at_top_k(realized_exog_lift_pct, model_exog_lift_pct, 0.10), 4)

    naive_wape = round(compute_wape(y_test, y_pred_naive), 2)
    naive_rmse = round(compute_rmse(y_test, y_pred_naive), 2)
    naive_p10 = round(compute_precision_at_top_k(true_expected_spike_scores, naive_spike_scores, 0.10), 4)
    naive_p10_realized = round(compute_precision_at_top_k(realized_exog_lift_pct, naive_exog_lift_pct, 0.10), 4)

    trained_at_utc = datetime.now(UTC)
    resolved_version = model_version or f"lgbm-{trained_at_utc.strftime('%Y%m%dT%H%M%SZ')}"

    metadata: dict[str, Any] = {
        "model_version": resolved_version,
        "trained_at_utc": trained_at_utc.isoformat(),
        "feature_schema_hash": FEATURE_SCHEMA_HASH,
        "feature_columns": list(FEATURE_COLUMNS),
        "categorical_columns": list(CATEGORICAL_COLUMNS),
        "best_iteration": int(getattr(model, "best_iteration_", None) or params["n_estimators"]),
        "split_rows": {
            "train": int(len(train_df)),
            "validation": int(len(val_df)),
            "holdout": int(len(test_df)),
        },
        "holdout_window_utc": {
            "start": pd.to_datetime(test_df["hour_utc"], utc=True).min().isoformat(),
            "end": pd.to_datetime(test_df["hour_utc"], utc=True).max().isoformat(),
        },
        "metrics": {
            "lgbm_wape_pct": lgbm_wape,
            "lgbm_rmse": lgbm_rmse,
            "lgbm_precision_at_top_10pct": lgbm_p10,
            "lgbm_precision_at_top_10pct_raw_lift": lgbm_p10_raw_lift,
            "lgbm_precision_at_top_10pct_realized": lgbm_p10_realized,
            "seasonal_naive_wape_pct": naive_wape,
            "seasonal_naive_rmse": naive_rmse,
            "seasonal_naive_precision_at_top_10pct": naive_p10,
            "seasonal_naive_precision_at_top_10pct_realized": naive_p10_realized,
        },
        "city_neutral_medians": city_neutral_medians,
    }

    bundle: dict[str, Any] = {
        "model": model,
        "model_version": resolved_version,
        "feature_columns": list(FEATURE_COLUMNS),
        "categorical_columns": list(CATEGORICAL_COLUMNS),
        "category_maps": category_maps,
        "city_neutral_medians": city_neutral_medians,
        "feature_schema_hash": FEATURE_SCHEMA_HASH,
        "metadata": metadata,
    }
    return bundle, metadata


def save_model_artifacts(
    bundle: dict[str, Any],
    metadata: dict[str, Any],
    *,
    local_dir: Path = MODEL_DIR,
    upload_s3: bool = True,
    config: dict[str, Any] | None = None,
) -> dict[str, str]:
    """Persist LightGBM joblib bundle + metadata.json to local cache and SeaweedFS S3."""
    version = str(bundle["model_version"])
    local_dir.mkdir(parents=True, exist_ok=True)
    local_joblib = local_dir / f"lgbm_demand_{version}.joblib"
    local_meta = local_dir / "metadata.json"
    local_latest = local_dir / "latest.json"

    joblib.dump(bundle, local_joblib, compress=3)
    meta_json = json.dumps(metadata, indent=2)
    local_meta.write_text(meta_json, encoding="utf-8")

    cfg = config or get_storage_and_olap_config()
    bucket = cfg["s3_bucket"]
    s3_joblib_uri = f"s3://{bucket}/models/lgbm_demand_{version}.joblib"
    s3_meta_uri = f"s3://{bucket}/models/metadata.json"
    s3_latest_uri = f"s3://{bucket}/models/latest.json"

    latest_payload = json.dumps(
        {
            "model_version": version,
            "s3_model_uri": s3_joblib_uri,
            "local_model_path": str(local_joblib),
            "feature_schema_hash": metadata["feature_schema_hash"],
            "trained_at_utc": metadata["trained_at_utc"],
        },
        indent=2,
    )
    local_latest.write_text(latest_payload, encoding="utf-8")

    result_paths = {
        "local_model_path": str(local_joblib),
        "local_metadata_path": str(local_meta),
        "local_latest_path": str(local_latest),
    }

    if upload_s3:
        fs = get_s3_filesystem(cfg)
        with fs.open(f"{bucket}/models/lgbm_demand_{version}.joblib", "wb") as f_out:
            f_out.write(local_joblib.read_bytes())
        with fs.open(f"{bucket}/models/metadata.json", "wb") as f_out:
            f_out.write(meta_json.encode("utf-8"))
        with fs.open(f"{bucket}/models/latest.json", "wb") as f_out:
            f_out.write(latest_payload.encode("utf-8"))
        result_paths.update(
            {
                "s3_model_uri": s3_joblib_uri,
                "s3_metadata_uri": s3_meta_uri,
                "s3_latest_uri": s3_latest_uri,
            }
        )

    return result_paths


def run_training(
    *,
    model_version: str | None = None,
    upload_s3: bool = True,
    config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Load Iceberg Gold/Silver data, train LightGBM counterfactual forecaster, and persist artifacts."""
    cfg = config or get_storage_and_olap_config()
    df = load_gold_training_frame(cfg)
    bundle, metadata = train_and_evaluate(df, model_version=model_version)
    paths = save_model_artifacts(bundle, metadata, upload_s3=upload_s3, config=cfg)
    return {**metadata, "artifacts": paths}


def main() -> None:
    parser = argparse.ArgumentParser(description="GeoSurge Counterfactual LightGBM Demand Trainer")
    parser.add_argument("--model-version", type=str, default=None, help="Optional explicit model version tag.")
    parser.add_argument("--no-s3", action="store_true", help="Skip uploading artifacts to SeaweedFS S3.")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    summary = run_training(model_version=args.model_version, upload_s3=not args.no_s3)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
