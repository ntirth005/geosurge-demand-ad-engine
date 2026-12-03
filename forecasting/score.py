"""Counterfactual LightGBM + interventional SHAP + Cold-Start Prior scorer with Iceberg & ClickHouse sync."""

from __future__ import annotations

import argparse
import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import clickhouse_connect
import joblib
import numpy as np
import pandas as pd
import pyarrow as pa
import shap

from forecasting.features import (
    COLD_START_MIN_HISTORY_DAYS,
    EXOGENOUS_DRIVER_GROUPS,
    FEATURE_COLUMNS,
    GOLD_PREDICTIONS_TABLE,
    MODEL_DIR,
    build_counterfactual_neutral_frame,
    get_s3_filesystem,
    get_storage_and_olap_config,
    load_iceberg_catalog,
    load_inference_context,
    prepare_model_matrix,
)
from shared.causal_demand import (
    compute_cold_start_prior,
    compute_recommended_multiplier,
    compute_spike_score,
)

logger = logging.getLogger("geosurge.forecasting.score")

GOLD_DEMAND_SCORES_CH_COLUMNS: list[str] = [
    "city_id",
    "pin_code",
    "zone_name",
    "lat",
    "lon",
    "cohort",
    "forecast_hour_utc",
    "temp_c",
    "precip_mm",
    "us_aqi",
    "event_intensity",
    "predicted_orders",
    "counterfactual_baseline_orders",
    "exogenous_lift_pct",
    "spike_score",
    "recommended_multiplier",
    "primary_driver",
    "primary_driver_category",
    "top_drivers_json",
    "scoring_mode",
    "model_version",
    "scored_at_utc",
]

GOLD_PREDICTIONS_ICEBERG_COLUMNS: list[str] = [
    "pin_code",
    "city_id",
    "cohort",
    "forecast_hour_utc",
    "predicted_orders",
    "counterfactual_baseline_orders",
    "exogenous_lift_pct",
    "spike_score",
    "recommended_multiplier",
    "primary_driver",
    "primary_driver_category",
    "top_drivers_json",
    "scoring_mode",
    "model_version",
    "scored_at_utc",
]


def load_model_bundle(
    *,
    model_version: str | None = None,
    local_dir: Path = MODEL_DIR,
    config: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    """Load latest (or specified) LightGBM joblib bundle from local cache or SeaweedFS S3."""
    if model_version is not None:
        candidate = local_dir / f"lgbm_demand_{model_version}.joblib"
        if candidate.exists():
            return joblib.load(candidate)
    else:
        latest_path = local_dir / "latest.json"
        if latest_path.exists():
            latest = json.loads(latest_path.read_text(encoding="utf-8"))
            local_model = Path(latest["local_model_path"])
            if local_model.exists():
                return joblib.load(local_model)

    cfg = config or get_storage_and_olap_config()
    bucket = cfg["s3_bucket"]
    try:
        fs = get_s3_filesystem(cfg)
        if model_version is None:
            latest_s3 = f"{bucket}/models/latest.json"
            if not fs.exists(latest_s3):
                return None
            with fs.open(latest_s3, "rb") as f_in:
                latest = json.loads(f_in.read().decode("utf-8"))
            model_version = str(latest["model_version"])

        remote_key = f"{bucket}/models/lgbm_demand_{model_version}.joblib"
        if not fs.exists(remote_key):
            return None
        local_dir.mkdir(parents=True, exist_ok=True)
        local_dest = local_dir / f"lgbm_demand_{model_version}.joblib"
        with fs.open(remote_key, "rb") as f_in:
            local_dest.write_bytes(f_in.read())
        return joblib.load(local_dest)
    except Exception as exc:
        logger.warning("Could not load LightGBM artifact from local cache or S3 (%s); will allow Cold-Start Prior.", exc)
        return None


def _format_driver_label(feature: str, row: dict[str, Any]) -> str:
    """Format human-readable explanation string matching Doc 3 / Doc 5 contracts."""
    if feature == "precip_mm":
        val = float(row.get("precip_mm", 0.0))
        return f"Heavy Rainfall ({val:.1f} mm/hr)" if val >= 7.5 else f"Rainfall ({val:.1f} mm/hr)"
    if feature == "precip_rolling_3h":
        return f"3h Rain Accumulation ({float(row.get('precip_rolling_3h', 0.0)):.1f} mm)"
    if feature == "precip_rolling_6h":
        return f"6h Rain Accumulation ({float(row.get('precip_rolling_6h', 0.0)):.1f} mm)"
    if feature == "precip_delta_1h":
        return f"Sudden Rain Onset (+{float(row.get('precip_delta_1h', 0.0)):.1f} mm/hr)"
    if feature == "is_heavy_rain":
        return f"Heavy Rain Threshold ({float(row.get('precip_mm', 0.0)):.1f} mm/hr)"
    if feature in ("apparent_temp_c", "temp_c"):
        return f"Afternoon Heatwave ({float(row.get('apparent_temp_c', row.get('temp_c', 0.0))):.1f} C)"
    if feature == "temp_anomaly_city_c":
        return f"Thermal Anomaly (+{float(row.get('temp_anomaly_city_c', 0.0)):.1f} C vs 7d)"
    if feature == "temp_delta_2h":
        return f"2h Temperature Shift ({float(row.get('temp_delta_2h', 0.0)):+.1f} C)"
    if feature == "humidity_pct":
        return f"High Humidity ({float(row.get('humidity_pct', 0.0)):.0f}%)"
    if feature == "wind_kmh":
        return f"Wind Gusts ({float(row.get('wind_kmh', 0.0)):.1f} km/h)"
    if feature in ("us_aqi", "is_severe_aqi"):
        return f"Severe Air Quality (AQI {int(round(float(row.get('us_aqi', 0.0))))})"
    if feature == "pm25_ugm3":
        return f"Elevated PM2.5 ({float(row.get('pm25_ugm3', 0.0)):.1f} ug/m3)"
    if feature in ("event_intensity", "is_cricket_window", "is_festival_day"):
        ev_name = str(row.get("event_name") or "").strip()
        return ev_name if ev_name else f"Local Event Surge ({float(row.get('event_intensity', 0.0)):.2f})"
    return feature


def _extract_shap_drivers_for_row(
    shap_row: np.ndarray,
    feature_index: dict[str, int],
    row_dict: dict[str, Any],
    spike_score: float,
) -> tuple[str, str, list[dict[str, Any]]]:
    """Extract normalized `primary_driver`, `primary_driver_category`, and top-3 SHAP drivers."""
    exog_items: list[tuple[str, str, float]] = []
    category_totals: dict[str, float] = {"RAIN": 0.0, "HEAT": 0.0, "AQI": 0.0, "EVENT": 0.0}

    for feat, cat in EXOGENOUS_DRIVER_GROUPS.items():
        idx = feature_index[feat]
        impact = float(shap_row[idx])
        if impact > 0.05:
            exog_items.append((feat, cat, impact))
            category_totals[cat] += impact

    exog_items.sort(key=lambda item: item[2], reverse=True)
    top_drivers = [
        {
            "driver": _format_driver_label(feat, row_dict),
            "feature": feat,
            "category": cat,
            "impact_orders": round(impact, 2),
        }
        for feat, cat, impact in exog_items[:3]
    ]

    if spike_score < 20.0 or not top_drivers:
        return "Normal Baseline Demand", "NONE", top_drivers

    winning_cat = max(category_totals.items(), key=lambda item: item[1])[0]
    matching_cat_driver = next((d["driver"] for d in top_drivers if d["category"] == winning_cat), top_drivers[0]["driver"])
    return str(matching_cat_driver), winning_cat, top_drivers


def score_features_dataframe(
    features_df: pd.DataFrame,
    *,
    bundle: dict[str, Any] | None,
    city_neutral_medians: dict[str, dict[str, float]] | None = None,
    cold_start_min_days: int = COLD_START_MIN_HISTORY_DAYS,
    scored_at_utc: datetime | None = None,
) -> pd.DataFrame:
    """Score inference DataFrame using LGBM (>=14d history) and Cold-Start Prior (<14d or no model)."""
    if features_df.empty:
        return pd.DataFrame(columns=GOLD_DEMAND_SCORES_CH_COLUMNS)

    now_utc = (scored_at_utc or datetime.now(UTC)).astimezone(UTC)
    df = features_df.copy().reset_index(drop=True)
    history_days = pd.to_numeric(df.get("history_days", 0.0), errors="coerce").fillna(0.0)
    use_lgbm_mask = (history_days >= float(cold_start_min_days)) & (bundle is not None)

    results: list[dict[str, Any] | None] = [None] * len(df)

    # 1. Cold-Start Prior rows (< 14 days history or missing LGBM model)
    cold_indices = np.where(~use_lgbm_mask.to_numpy())[0]
    for idx in cold_indices:
        rec = df.iloc[int(idx)].to_dict()
        ev_name = str(rec.get("event_name") or "").strip() or None
        cs_res = compute_cold_start_prior(
            baseline_hourly_orders=float(rec["baseline_hourly_orders"]),
            ts_utc=pd.Timestamp(rec["forecast_hour_utc"]).to_pydatetime(),
            precip_mm=float(rec["precip_mm"]),
            apparent_temp_c=float(rec["apparent_temp_c"]),
            us_aqi=float(rec["us_aqi"]),
            event_intensity=float(rec["event_intensity"]),
            event_name=ev_name,
        )
        results[int(idx)] = {
            "city_id": str(rec["city_id"]),
            "pin_code": str(rec["pin_code"]),
            "zone_name": str(rec["zone_name"]),
            "lat": float(rec["lat"]),
            "lon": float(rec["lon"]),
            "cohort": str(rec["cohort"]),
            "forecast_hour_utc": pd.Timestamp(rec["forecast_hour_utc"]).tz_convert("UTC").to_pydatetime(),
            "temp_c": float(rec["temp_c"]),
            "precip_mm": float(rec["precip_mm"]),
            "us_aqi": int(round(float(rec["us_aqi"]))),
            "event_intensity": float(rec["event_intensity"]),
            "predicted_orders": cs_res.predicted_orders,
            "counterfactual_baseline_orders": cs_res.counterfactual_baseline_orders,
            "exogenous_lift_pct": cs_res.exogenous_lift_pct,
            "spike_score": cs_res.spike_score,
            "recommended_multiplier": cs_res.recommended_multiplier,
            "primary_driver": cs_res.primary_driver,
            "primary_driver_category": cs_res.primary_driver_category,
            "top_drivers_json": json.dumps(cs_res.top_drivers),
            "scoring_mode": "COLD_START_PRIOR",
            "model_version": "cold_start_prior_v1",
            "scored_at_utc": now_utc,
        }

    # 2. LightGBM Counterfactual + Interventional SHAP rows (>= 14 days history)
    lgbm_indices = np.where(use_lgbm_mask.to_numpy())[0]
    if len(lgbm_indices) > 0 and bundle is not None:
        model = bundle["model"]
        category_maps = bundle["category_maps"]
        resolved_medians = city_neutral_medians or bundle.get("city_neutral_medians") or {}
        model_version = str(bundle["model_version"])

        lgbm_df = df.iloc[lgbm_indices].copy()
        neutral_df = build_counterfactual_neutral_frame(lgbm_df, resolved_medians)

        X_actual = prepare_model_matrix(lgbm_df, category_maps)
        X_neutral = prepare_model_matrix(neutral_df, category_maps)

        y_actual = np.maximum(0.0, model.predict(X_actual))
        y_base = np.maximum(0.0, model.predict(X_neutral))

        # Per-pin interventional TreeExplainer against each pin's own counterfactual X_neutral background
        feature_index = {feat: pos for pos, feat in enumerate(FEATURE_COLUMNS)}
        shap_matrix = np.zeros((len(lgbm_df), len(FEATURE_COLUMNS)), dtype=np.float64)
        for _, pin_positions in lgbm_df.groupby("pin_code").groups.items():
            local_pos = [lgbm_df.index.get_loc(idx_label) for idx_label in pin_positions]
            bg_pin = X_neutral.iloc[local_pos]
            x_pin = X_actual.iloc[local_pos]
            explainer = shap.TreeExplainer(
                model,
                data=bg_pin,
                feature_perturbation="interventional",
            )
            sv_pin = explainer.shap_values(x_pin, check_additivity=False)
            shap_matrix[local_pos, :] = np.asarray(sv_pin, dtype=np.float64)

        for local_i, orig_idx in enumerate(lgbm_indices):
            rec = df.iloc[int(orig_idx)].to_dict()
            pred_val = float(y_actual[local_i])
            base_val = float(y_base[local_i])
            lift_pct, spike_score = compute_spike_score(pred_val, base_val)
            rec_mult = compute_recommended_multiplier(spike_score)
            primary_driver, primary_cat, top_drivers = _extract_shap_drivers_for_row(
                shap_matrix[local_i],
                feature_index,
                rec,
                spike_score,
            )
            results[int(orig_idx)] = {
                "city_id": str(rec["city_id"]),
                "pin_code": str(rec["pin_code"]),
                "zone_name": str(rec["zone_name"]),
                "lat": float(rec["lat"]),
                "lon": float(rec["lon"]),
                "cohort": str(rec["cohort"]),
                "forecast_hour_utc": pd.Timestamp(rec["forecast_hour_utc"]).tz_convert("UTC").to_pydatetime(),
                "temp_c": float(rec["temp_c"]),
                "precip_mm": float(rec["precip_mm"]),
                "us_aqi": int(round(float(rec["us_aqi"]))),
                "event_intensity": float(rec["event_intensity"]),
                "predicted_orders": round(pred_val, 2),
                "counterfactual_baseline_orders": round(base_val, 2),
                "exogenous_lift_pct": lift_pct,
                "spike_score": spike_score,
                "recommended_multiplier": rec_mult,
                "primary_driver": primary_driver,
                "primary_driver_category": primary_cat,
                "top_drivers_json": json.dumps(top_drivers),
                "scoring_mode": "LGBM",
                "model_version": model_version,
                "scored_at_utc": now_utc,
            }

    return pd.DataFrame([row for row in results if row is not None], columns=GOLD_DEMAND_SCORES_CH_COLUMNS)


def write_predictions_to_iceberg(scored_df: pd.DataFrame, config: dict[str, Any] | None = None) -> int:
    """Append scored forecast predictions into Iceberg `geosurge_lake.gold.demand_predictions`."""
    if scored_df.empty:
        return 0

    cfg = config or get_storage_and_olap_config()
    catalog = load_iceberg_catalog(cfg)
    table = catalog.load_table(GOLD_PREDICTIONS_TABLE)

    iceberg_df = scored_df[GOLD_PREDICTIONS_ICEBERG_COLUMNS].copy()
    iceberg_df["forecast_hour_utc"] = pd.to_datetime(iceberg_df["forecast_hour_utc"], utc=True)
    iceberg_df["scored_at_utc"] = pd.to_datetime(iceberg_df["scored_at_utc"], utc=True)

    pa_schema = pa.schema(
        [
            pa.field("pin_code", pa.string()),
            pa.field("city_id", pa.string()),
            pa.field("cohort", pa.string()),
            pa.field("forecast_hour_utc", pa.timestamp("us", tz="UTC")),
            pa.field("predicted_orders", pa.float64()),
            pa.field("counterfactual_baseline_orders", pa.float64()),
            pa.field("exogenous_lift_pct", pa.float64()),
            pa.field("spike_score", pa.float64()),
            pa.field("recommended_multiplier", pa.float64()),
            pa.field("primary_driver", pa.string()),
            pa.field("primary_driver_category", pa.string()),
            pa.field("top_drivers_json", pa.string()),
            pa.field("scoring_mode", pa.string()),
            pa.field("model_version", pa.string()),
            pa.field("scored_at_utc", pa.timestamp("us", tz="UTC")),
        ]
    )
    arrow_table = pa.Table.from_pandas(iceberg_df, schema=pa_schema, preserve_index=False)
    table.append(arrow_table)
    return len(iceberg_df)


def sync_predictions_to_clickhouse(scored_df: pd.DataFrame, config: dict[str, Any] | None = None) -> int:
    """Insert enriched scored forecasts into ClickHouse `geosurge_olap.gold_demand_scores`."""
    if scored_df.empty:
        return 0

    cfg = config or get_storage_and_olap_config()
    client = clickhouse_connect.get_client(
        host=cfg["clickhouse_host"],
        port=cfg["clickhouse_port"],
        database=cfg["clickhouse_db"],
        username=cfg["clickhouse_user"],
        password=cfg["clickhouse_password"],
    )
    rows = []
    for rec in scored_df[GOLD_DEMAND_SCORES_CH_COLUMNS].to_dict(orient="records"):
        rows.append(
            [
                str(rec["city_id"]),
                str(rec["pin_code"]),
                str(rec["zone_name"]),
                float(rec["lat"]),
                float(rec["lon"]),
                str(rec["cohort"]),
                pd.Timestamp(rec["forecast_hour_utc"]).tz_convert("UTC").to_pydatetime(),
                float(rec["temp_c"]),
                float(rec["precip_mm"]),
                int(rec["us_aqi"]),
                float(rec["event_intensity"]),
                float(rec["predicted_orders"]),
                float(rec["counterfactual_baseline_orders"]),
                float(rec["exogenous_lift_pct"]),
                float(rec["spike_score"]),
                float(rec["recommended_multiplier"]),
                str(rec["primary_driver"]),
                str(rec["primary_driver_category"]),
                str(rec["top_drivers_json"]),
                str(rec["scoring_mode"]),
                str(rec["model_version"]),
                pd.Timestamp(rec["scored_at_utc"]).tz_convert("UTC").to_pydatetime(),
            ]
        )
    client.insert("gold_demand_scores", rows, column_names=GOLD_DEMAND_SCORES_CH_COLUMNS)
    client.close()
    return len(rows)


def run_scoring(
    *,
    horizon_hours: int = 24,
    start_hour_utc: datetime | None = None,
    model_version: str | None = None,
    dry_run: bool = False,
    config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build 24h inference features, score LGBM + Cold-Start + SHAP, and sync Iceberg & ClickHouse."""
    cfg = config or get_storage_and_olap_config()
    features_df, city_neutral_medians, pin_history_days = load_inference_context(
        start_hour_utc=start_hour_utc,
        horizon_hours=horizon_hours,
        config=cfg,
    )
    bundle = load_model_bundle(model_version=model_version, config=cfg)
    scored_df = score_features_dataframe(
        features_df,
        bundle=bundle,
        city_neutral_medians=city_neutral_medians,
        cold_start_min_days=COLD_START_MIN_HISTORY_DAYS,
    )

    iceberg_rows = 0
    clickhouse_rows = 0
    if not dry_run and not scored_df.empty:
        iceberg_rows = write_predictions_to_iceberg(scored_df, cfg)
        clickhouse_rows = sync_predictions_to_clickhouse(scored_df, cfg)

    mode_counts = scored_df["scoring_mode"].value_counts().to_dict() if not scored_df.empty else {}
    driver_counts = scored_df["primary_driver_category"].value_counts().to_dict() if not scored_df.empty else {}

    return {
        "scored_rows": int(len(scored_df)),
        "iceberg_rows_written": int(iceberg_rows),
        "clickhouse_rows_inserted": int(clickhouse_rows),
        "horizon_hours": int(horizon_hours),
        "forecast_start_utc": (
            pd.to_datetime(scored_df["forecast_hour_utc"], utc=True).min().isoformat()
            if not scored_df.empty
            else None
        ),
        "forecast_end_utc": (
            pd.to_datetime(scored_df["forecast_hour_utc"], utc=True).max().isoformat()
            if not scored_df.empty
            else None
        ),
        "scoring_mode_counts": {str(k): int(v) for k, v in mode_counts.items()},
        "primary_driver_category_counts": {str(k): int(v) for k, v in driver_counts.items()},
        "min_pin_history_days": min(pin_history_days.values()) if pin_history_days else 0.0,
        "max_spike_score": float(scored_df["spike_score"].max()) if not scored_df.empty else 0.0,
        "model_version": (
            str(scored_df["model_version"].iloc[0]) if not scored_df.empty else None
        ),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="GeoSurge Counterfactual LightGBM & SHAP Scorer")
    parser.add_argument("--horizon-hours", type=int, default=24, help="Forecast horizon length in hours.")
    parser.add_argument(
        "--start-hour-utc",
        type=str,
        default=None,
        help="Optional ISO-8601 UTC start hour (defaults to current UTC hour).",
    )
    parser.add_argument("--model-version", type=str, default=None, help="Optional explicit LightGBM model version.")
    parser.add_argument("--dry-run", action="store_true", help="Compute scores without writing Iceberg/ClickHouse.")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    start_dt = (
        datetime.fromisoformat(args.start_hour_utc.replace("Z", "+00:00")).astimezone(UTC)
        if args.start_hour_utc
        else None
    )
    summary = run_scoring(
        horizon_hours=args.horizon_hours,
        start_hour_utc=start_dt,
        model_version=args.model_version,
        dry_run=args.dry_run,
    )
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
