"""Canonical 30-feature engineering, PyIceberg loaders, counterfactual neutralizer, and lag/history builder."""

from __future__ import annotations

import hashlib
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

from shared import load_events_calendar_raw, load_pincodes_raw
from shared.causal_demand import ad_conversion_lift

IST_ZONE = ZoneInfo("Asia/Kolkata")
ICEBERG_NAMESPACE = "geosurge_lake"
SILVER_TABLE = "silver.spatiotemporal_hourly"
GOLD_FEATURES_TABLE = "gold.hourly_demand_features"
GOLD_PREDICTIONS_TABLE = "gold.demand_predictions"
BRONZE_WEATHER_TABLE = "bronze.weather_raw"
BRONZE_EVENTS_TABLE = "bronze.events_raw"

COLD_START_MIN_HISTORY_DAYS = int(os.getenv("COLD_START_MIN_HISTORY_DAYS", "14"))
MODEL_DIR = Path(__file__).resolve().parent.parent / "models"

CATEGORICAL_COLUMNS: tuple[str, ...] = ("pin_code", "city_id")

FEATURE_COLUMNS: tuple[str, ...] = (
    # Spatial & Static (3)
    "pin_code",
    "city_id",
    "baseline_hourly_orders",
    # IST Cyclical Time (8)
    "ist_hour",
    "ist_dow",
    "hour_sin",
    "hour_cos",
    "dow_sin",
    "dow_cos",
    "is_weekend",
    "is_meal_peak",
    # Precipitation (5)
    "precip_mm",
    "precip_rolling_3h",
    "precip_rolling_6h",
    "precip_delta_1h",
    "is_heavy_rain",
    # Thermal & Wind (6)
    "temp_c",
    "apparent_temp_c",
    "temp_delta_2h",
    "temp_anomaly_city_c",
    "humidity_pct",
    "wind_kmh",
    # Air Quality (3)
    "pm25_ugm3",
    "us_aqi",
    "is_severe_aqi",
    # Local Events (3)
    "event_intensity",
    "is_cricket_window",
    "is_festival_day",
    # Horizon-Safe Lags (2)
    "orders_lag_24h",
    "orders_lag_168h",
)

FEATURE_SCHEMA_HASH: str = hashlib.sha256(",".join(FEATURE_COLUMNS).encode("utf-8")).hexdigest()[:16]

EXOGENOUS_DRIVER_GROUPS: dict[str, str] = {
    "precip_mm": "RAIN",
    "precip_rolling_3h": "RAIN",
    "precip_rolling_6h": "RAIN",
    "precip_delta_1h": "RAIN",
    "is_heavy_rain": "RAIN",
    "temp_c": "HEAT",
    "apparent_temp_c": "HEAT",
    "temp_delta_2h": "HEAT",
    "temp_anomaly_city_c": "HEAT",
    "humidity_pct": "HEAT",
    "wind_kmh": "HEAT",
    "pm25_ugm3": "AQI",
    "us_aqi": "AQI",
    "is_severe_aqi": "AQI",
    "event_intensity": "EVENT",
    "is_cricket_window": "EVENT",
    "is_festival_day": "EVENT",
}

NEUTRAL_DEFAULTS: dict[str, float] = {
    "temp_c": 28.0,
    "humidity_pct": 60.0,
    "wind_kmh": 10.0,
    "us_aqi": 60.0,
    "pm25_ugm3": 18.0,
}


def is_running_in_docker() -> bool:
    """Detect whether execution is inside a Linux container."""
    return Path("/.dockerenv").exists()


def get_storage_and_olap_config() -> dict[str, Any]:
    """Resolve Iceberg REST, SeaweedFS S3, and ClickHouse endpoints for host vs Docker execution."""
    in_docker = is_running_in_docker()
    return {
        "iceberg_rest_uri": os.getenv(
            "ICEBERG_REST_URI",
            "http://iceberg-rest:8181" if in_docker else "http://localhost:8181",
        ),
        "s3_endpoint": os.getenv(
            "S3_ENDPOINT",
            "http://seaweedfs-s3:8333" if in_docker else "http://localhost:8333",
        ),
        "s3_bucket": os.getenv("S3_BUCKET", "geosurge-warehouse"),
        "aws_region": os.getenv("AWS_REGION", "us-east-1"),
        "aws_access_key_id": os.getenv("AWS_ACCESS_KEY_ID", "geosurge_admin"),
        "aws_secret_access_key": os.getenv("AWS_SECRET_ACCESS_KEY", "geosurge_secret_key"),
        "clickhouse_host": os.getenv(
            "CLICKHOUSE_HOST",
            "clickhouse" if in_docker else "localhost",
        ),
        "clickhouse_port": int(os.getenv("CLICKHOUSE_PORT", "8123")),
        "clickhouse_db": os.getenv("CLICKHOUSE_DB", "geosurge_olap"),
        "clickhouse_user": os.getenv("CLICKHOUSE_USER", "geosurge"),
        "clickhouse_password": os.getenv("CLICKHOUSE_PASSWORD", "geosurge_dev"),
    }


def load_iceberg_catalog(config: dict[str, Any] | None = None) -> Any:
    """Create a PyIceberg REST catalog connected to GeoSurge SeaweedFS S3."""
    from pyiceberg.catalog import load_catalog

    cfg = config or get_storage_and_olap_config()
    return load_catalog(
        ICEBERG_NAMESPACE,
        **{
            "type": "rest",
            "uri": cfg["iceberg_rest_uri"],
            "s3.endpoint": cfg["s3_endpoint"],
            "s3.region": cfg["aws_region"],
            "s3.access-key-id": cfg["aws_access_key_id"],
            "s3.secret-access-key": cfg["aws_secret_access_key"],
            "s3.path-style-access": "true",
        },
    )


def get_s3_filesystem(config: dict[str, Any] | None = None) -> Any:
    """Create an `s3fs.S3FileSystem` pointing at SeaweedFS S3 for model artifact I/O."""
    import s3fs

    cfg = config or get_storage_and_olap_config()
    return s3fs.S3FileSystem(
        key=cfg["aws_access_key_id"],
        secret=cfg["aws_secret_access_key"],
        endpoint_url=cfg["s3_endpoint"],
        client_kwargs={"region_name": cfg["aws_region"]},
        config_kwargs={"s3": {"addressing_style": "path"}},
    )


def build_category_maps(df: pd.DataFrame | None = None) -> dict[str, dict[str, int]]:
    """Build deterministic 1-indexed categorical code mappings aligned with shared/pincodes.json."""
    pincodes = load_pincodes_raw()
    pins = sorted({str(p["pin_code"]) for p in pincodes})
    cities = sorted({str(p["city_id"]) for p in pincodes})
    if df is not None and not df.empty:
        pins = sorted(set(pins) | {str(v) for v in df["pin_code"].dropna().unique()})
        cities = sorted(set(cities) | {str(v) for v in df["city_id"].dropna().unique()})
    return {
        "pin_code": {val: idx + 1 for idx, val in enumerate(pins)},
        "city_id": {val: idx + 1 for idx, val in enumerate(cities)},
    }


def prepare_model_matrix(
    df: pd.DataFrame,
    category_maps: dict[str, dict[str, int]] | None = None,
) -> pd.DataFrame:
    """Return an ordered numeric 30-column DataFrame compatible with LightGBM categoricals and SHAP."""
    missing = [col for col in FEATURE_COLUMNS if col not in df.columns]
    if missing:
        raise ValueError(f"Missing required feature columns: {missing}")

    maps = category_maps or build_category_maps(df)
    matrix = pd.DataFrame(index=df.index)
    for col in FEATURE_COLUMNS:
        if col in CATEGORICAL_COLUMNS:
            mapping = maps[col]
            matrix[col] = (
                df[col]
                .astype(str)
                .map(mapping)
                .fillna(0)
                .astype(np.int32)
            )
        else:
            matrix[col] = pd.to_numeric(df[col], errors="coerce").fillna(0.0).astype(np.float64)
    return matrix


def compute_city_neutral_medians(df: pd.DataFrame) -> dict[str, dict[str, float]]:
    """Compute per-city baseline neutral medians (temp_c, humidity_pct, wind_kmh) for counterfactual pass."""
    medians: dict[str, dict[str, float]] = {}
    if df.empty or "city_id" not in df.columns:
        return medians

    for city_id, group in df.groupby(df["city_id"].astype(str)):
        medians[city_id] = {
            "temp_c": float(pd.to_numeric(group["temp_c"], errors="coerce").median()),
            "humidity_pct": float(pd.to_numeric(group["humidity_pct"], errors="coerce").median()),
            "wind_kmh": float(pd.to_numeric(group["wind_kmh"], errors="coerce").median()),
        }
        for key, default_val in (
            ("temp_c", NEUTRAL_DEFAULTS["temp_c"]),
            ("humidity_pct", NEUTRAL_DEFAULTS["humidity_pct"]),
            ("wind_kmh", NEUTRAL_DEFAULTS["wind_kmh"]),
        ):
            if np.isnan(medians[city_id][key]):
                medians[city_id][key] = default_val
    return medians


def build_counterfactual_neutral_frame(
    df: pd.DataFrame,
    city_neutral_medians: dict[str, dict[str, float]] | None = None,
) -> pd.DataFrame:
    """Zero out all exogenous weather, AQI, and event shocks per Doc 3 Section 3.4."""
    neutral = df.copy()
    medians = city_neutral_medians if city_neutral_medians is not None else compute_city_neutral_medians(df)

    city_series = neutral["city_id"].astype(str)
    neutral_temp = city_series.map(
        lambda c: medians.get(c, {}).get("temp_c", NEUTRAL_DEFAULTS["temp_c"])
    ).astype(np.float64)
    neutral_humidity = city_series.map(
        lambda c: medians.get(c, {}).get("humidity_pct", NEUTRAL_DEFAULTS["humidity_pct"])
    ).astype(np.float64)
    neutral_wind = city_series.map(
        lambda c: medians.get(c, {}).get("wind_kmh", NEUTRAL_DEFAULTS["wind_kmh"])
    ).astype(np.float64)

    neutral["precip_mm"] = 0.0
    neutral["precip_rolling_3h"] = 0.0
    neutral["precip_rolling_6h"] = 0.0
    neutral["precip_delta_1h"] = 0.0
    neutral["is_heavy_rain"] = 0

    neutral["temp_c"] = neutral_temp
    neutral["apparent_temp_c"] = np.minimum(
        pd.to_numeric(neutral["apparent_temp_c"], errors="coerce").fillna(NEUTRAL_DEFAULTS["temp_c"]),
        30.0,
    )
    neutral["temp_delta_2h"] = 0.0
    neutral["temp_anomaly_city_c"] = 0.0
    neutral["humidity_pct"] = neutral_humidity
    neutral["wind_kmh"] = neutral_wind

    neutral["us_aqi"] = NEUTRAL_DEFAULTS["us_aqi"]
    neutral["pm25_ugm3"] = NEUTRAL_DEFAULTS["pm25_ugm3"]
    neutral["is_severe_aqi"] = 0

    neutral["event_intensity"] = 0.0
    neutral["is_cricket_window"] = 0
    neutral["is_festival_day"] = 0
    return neutral


def _ensure_utc_series(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, utc=True)


def load_gold_training_frame(config: dict[str, Any] | None = None) -> pd.DataFrame:
    """Load Gold 30-feature matrix joined with Silver `avg_active_multiplier` and de-boosted organic target."""
    catalog = load_iceberg_catalog(config)
    gold_df = catalog.load_table(GOLD_FEATURES_TABLE).scan().to_pandas()
    silver_df = catalog.load_table(SILVER_TABLE).scan(
        selected_fields=("pin_code", "hour_utc", "avg_active_multiplier"),
    ).to_pandas()

    gold_df["pin_code"] = gold_df["pin_code"].astype(str)
    gold_df["city_id"] = gold_df["city_id"].astype(str)
    gold_df["hour_utc"] = _ensure_utc_series(gold_df["hour_utc"])

    silver_df["pin_code"] = silver_df["pin_code"].astype(str)
    silver_df["hour_utc"] = _ensure_utc_series(silver_df["hour_utc"])
    silver_df = silver_df.drop_duplicates(subset=["pin_code", "hour_utc"], keep="last")

    merged = gold_df.merge(silver_df, on=["pin_code", "hour_utc"], how="left")
    merged["avg_active_multiplier"] = pd.to_numeric(
        merged["avg_active_multiplier"], errors="coerce"
    ).fillna(1.0)
    merged["target_order_count"] = pd.to_numeric(merged["target_order_count"], errors="coerce")

    lifts = merged["avg_active_multiplier"].map(lambda m: ad_conversion_lift(float(m)))
    merged["organic_target_orders"] = merged["target_order_count"] / np.maximum(lifts, 1.0)
    merged = merged.sort_values(["hour_utc", "pin_code"]).reset_index(drop=True)
    return merged


def compute_pin_history_days(silver_df: pd.DataFrame) -> dict[str, float]:
    """Compute observed non-null POS history depth (in days) per pin_code from Silver."""
    if silver_df.empty:
        return {}
    valid = silver_df.dropna(subset=["order_count"]).copy()
    if valid.empty:
        return {}
    valid["pin_code"] = valid["pin_code"].astype(str)
    valid["hour_utc"] = _ensure_utc_series(valid["hour_utc"])
    counts = valid.groupby("pin_code")["hour_utc"].nunique()
    return {str(pin): round(float(hours) / 24.0, 4) for pin, hours in counts.items()}


def _resolve_active_events(
    events_df: pd.DataFrame,
    pin_codes: list[dict[str, Any]],
    horizon_hours: list[datetime],
) -> dict[tuple[str, datetime], tuple[float, str, str]]:
    """Map `(pin_code, hour_utc)` -> `(event_intensity, primary_event_category, event_name)`."""
    result: dict[tuple[str, datetime], tuple[float, str, str]] = {}
    if events_df.empty:
        return result

    ev = events_df.copy()
    ev["starts_at_utc"] = _ensure_utc_series(ev["starts_at_utc"])
    ev["ends_at_utc"] = _ensure_utc_series(ev["ends_at_utc"])
    ev["city_id"] = ev["city_id"].astype(str)
    ev["intensity_score"] = pd.to_numeric(ev["intensity_score"], errors="coerce").fillna(0.0)
    ev["event_category"] = ev["event_category"].fillna("NONE").astype(str)
    ev["event_name"] = ev["event_name"].fillna("").astype(str)
    ev["is_city_wide"] = ev["is_city_wide"].fillna(True).astype(bool)
    if "pin_code" not in ev.columns:
        ev["pin_code"] = None

    for row in ev.itertuples(index=False):
        starts = row.starts_at_utc.to_pydatetime()
        ends = row.ends_at_utc.to_pydatetime()
        city_id = str(row.city_id)
        intensity = float(row.intensity_score)
        category = str(row.event_category)
        name = str(row.event_name)
        is_city_wide = bool(row.is_city_wide)
        ev_pin = None if pd.isna(row.pin_code) else str(row.pin_code)

        matching_pins = [
            str(p["pin_code"])
            for p in pin_codes
            if str(p["city_id"]) == city_id and (is_city_wide or str(p["pin_code"]) == ev_pin)
        ]
        for hour_utc in horizon_hours:
            if starts <= hour_utc <= ends:
                for pin in matching_pins:
                    key = (pin, hour_utc)
                    prev = result.get(key)
                    if prev is None or intensity > prev[0]:
                        result[key] = (intensity, category, name)
    return result


def build_inference_features_from_frames(
    pincodes: list[dict[str, Any]],
    silver_df: pd.DataFrame,
    weather_forecast_df: pd.DataFrame,
    events_df: pd.DataFrame,
    start_hour_utc: datetime,
    horizon_hours: int = 24,
) -> tuple[pd.DataFrame, dict[str, dict[str, float]], dict[str, float]]:
    """Build exact 30-feature inference matrix + enrichment metadata without PySpark."""
    start_dt = start_hour_utc.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
    target_hours = [start_dt + timedelta(hours=offset) for offset in range(horizon_hours)]
    end_dt = target_hours[-1]
    hist_start_dt = start_dt - timedelta(hours=168)

    silver = silver_df.copy()
    if not silver.empty:
        silver["pin_code"] = silver["pin_code"].astype(str)
        silver["city_id"] = silver["city_id"].astype(str)
        silver["hour_utc"] = _ensure_utc_series(silver["hour_utc"])
        silver = silver.sort_values(["pin_code", "hour_utc"]).drop_duplicates(
            subset=["pin_code", "hour_utc"], keep="last"
        )

    pin_history_days = compute_pin_history_days(silver)
    silver_recent = (
        silver[(silver["hour_utc"] >= hist_start_dt) & (silver["hour_utc"] < start_dt)].copy()
        if not silver.empty
        else pd.DataFrame()
    )
    city_neutral_medians = compute_city_neutral_medians(
        silver_recent if not silver_recent.empty else silver
    )

    # Deduplicate latest forecast row per (pin_code, hour_utc)
    fc = weather_forecast_df.copy()
    if not fc.empty:
        fc["pin_code"] = fc["pin_code"].astype(str)
        fc["city_id"] = fc["city_id"].astype(str)
        fc["hour_utc"] = _ensure_utc_series(fc["event_ts_utc"]).dt.floor("h")
        sort_cols = [c for c in ("forecast_issued_at_utc", "ingested_at_utc") if c in fc.columns]
        if sort_cols:
            for sc in sort_cols:
                fc[sc] = _ensure_utc_series(fc[sc])
            fc = fc.sort_values(sort_cols)
        fc = fc.drop_duplicates(subset=["pin_code", "hour_utc"], keep="last")

    # Fast lookup dictionaries
    fc_lookup: dict[tuple[str, datetime], dict[str, Any]] = {}
    if not fc.empty:
        for row in fc.to_dict(orient="records"):
            fc_lookup[(str(row["pin_code"]), row["hour_utc"].to_pydatetime())] = row

    silver_wx_lookup: dict[tuple[str, datetime], dict[str, Any]] = {}
    order_lookup: dict[tuple[str, datetime], float] = {}
    if not silver_recent.empty:
        for row in silver_recent.to_dict(orient="records"):
            h_dt = row["hour_utc"].to_pydatetime()
            p_str = str(row["pin_code"])
            silver_wx_lookup[(p_str, h_dt)] = row
            if row.get("order_count") is not None and not pd.isna(row["order_count"]):
                order_lookup[(p_str, h_dt)] = float(row["order_count"])

    # Build combined weather timeline per pin covering [start_dt - 168h, end_dt] for rolling/deltas/city avg
    pin_meta = {str(p["pin_code"]): p for p in pincodes}
    timeline_records: list[dict[str, Any]] = []
    wx_start_dt = start_dt - timedelta(hours=168)
    total_wx_hours = int((end_dt - wx_start_dt).total_seconds() // 3600) + 1
    all_wx_hours = [wx_start_dt + timedelta(hours=h) for h in range(total_wx_hours)]

    for pin_code, meta in pin_meta.items():
        city_id = str(meta["city_id"])
        fallback_wx = {
            "temp_c": city_neutral_medians.get(city_id, {}).get("temp_c", NEUTRAL_DEFAULTS["temp_c"]),
            "apparent_temp_c": city_neutral_medians.get(city_id, {}).get("temp_c", 29.0),
            "precip_mm": 0.0,
            "humidity_pct": city_neutral_medians.get(city_id, {}).get("humidity_pct", NEUTRAL_DEFAULTS["humidity_pct"]),
            "wind_kmh": city_neutral_medians.get(city_id, {}).get("wind_kmh", NEUTRAL_DEFAULTS["wind_kmh"]),
            "pm25_ugm3": NEUTRAL_DEFAULTS["pm25_ugm3"],
            "us_aqi": NEUTRAL_DEFAULTS["us_aqi"],
        }
        last_seen = dict(fallback_wx)
        for hour_utc in all_wx_hours:
            src = (
                fc_lookup.get((pin_code, hour_utc))
                if hour_utc >= start_dt
                else silver_wx_lookup.get((pin_code, hour_utc)) or fc_lookup.get((pin_code, hour_utc))
            )
            if src is not None:
                def _finite_or(val: Any, fallback: float) -> float:
                    if val is None or pd.isna(val):
                        return fallback
                    fval = float(val)
                    return fallback if np.isnan(fval) else fval

                last_seen = {
                    "temp_c": _finite_or(src.get("temp_c"), last_seen["temp_c"]),
                    "apparent_temp_c": _finite_or(src.get("apparent_temp_c"), last_seen["apparent_temp_c"]),
                    "precip_mm": _finite_or(src.get("precip_mm"), 0.0),
                    "humidity_pct": _finite_or(src.get("humidity_pct"), last_seen["humidity_pct"]),
                    "wind_kmh": _finite_or(src.get("wind_kmh"), last_seen["wind_kmh"]),
                    "pm25_ugm3": _finite_or(src.get("pm25_ugm3"), last_seen["pm25_ugm3"]),
                    "us_aqi": _finite_or(src.get("us_aqi"), last_seen["us_aqi"]),
                }
            timeline_records.append(
                {
                    "pin_code": pin_code,
                    "city_id": city_id,
                    "hour_utc": hour_utc,
                    **last_seen,
                }
            )

    wx_df = pd.DataFrame(timeline_records).sort_values(["pin_code", "hour_utc"]).reset_index(drop=True)
    wx_df["precip_rolling_3h"] = (
        wx_df.groupby("pin_code")["precip_mm"].transform(lambda s: s.rolling(3, min_periods=1).sum())
    )
    wx_df["precip_rolling_6h"] = (
        wx_df.groupby("pin_code")["precip_mm"].transform(lambda s: s.rolling(6, min_periods=1).sum())
    )
    wx_df["precip_delta_1h"] = wx_df["precip_mm"] - wx_df.groupby("pin_code")["precip_mm"].shift(1).fillna(wx_df["precip_mm"])
    wx_df["temp_delta_2h"] = wx_df["temp_c"] - wx_df.groupby("pin_code")["temp_c"].shift(2).fillna(wx_df["temp_c"])

    # 7-day rolling city temperature average (up to 168 * 10 rows per city)
    city_hourly_temp = (
        wx_df.groupby(["city_id", "hour_utc"], as_index=False)["temp_c"]
        .mean()
        .sort_values(["city_id", "hour_utc"])
    )
    city_hourly_temp["_city_temp_7d_avg"] = (
        city_hourly_temp.groupby("city_id")["temp_c"].transform(lambda s: s.rolling(169, min_periods=1).mean())
    )
    wx_df = wx_df.merge(
        city_hourly_temp[["city_id", "hour_utc", "_city_temp_7d_avg"]],
        on=["city_id", "hour_utc"],
        how="left",
    )
    wx_df["temp_anomaly_city_c"] = wx_df["temp_c"] - wx_df["_city_temp_7d_avg"]

    target_set = set(target_hours)
    future_wx = wx_df[wx_df["hour_utc"].isin(target_set)].copy()
    event_map = _resolve_active_events(events_df, pincodes, target_hours)

    rows: list[dict[str, Any]] = []
    for rec in future_wx.to_dict(orient="records"):
        pin_code = str(rec["pin_code"])
        meta = pin_meta[pin_code]
        hour_utc = rec["hour_utc"].to_pydatetime()
        ist_dt = hour_utc.astimezone(IST_ZONE)
        ist_hour = ist_dt.hour
        ist_dow = ist_dt.weekday()
        baseline_orders = float(meta["baseline_hourly_orders"])

        ev_intensity, ev_category, ev_name = event_map.get((pin_code, hour_utc), (0.0, "NONE", ""))
        lag_168h = order_lookup.get((pin_code, hour_utc - timedelta(hours=168)))
        lag_24h = order_lookup.get((pin_code, hour_utc - timedelta(hours=24)))
        resolved_168h = lag_168h if lag_168h is not None else baseline_orders
        resolved_24h = lag_24h if lag_24h is not None else resolved_168h

        precip_mm = float(rec["precip_mm"])
        us_aqi = float(rec["us_aqi"])

        rows.append(
            {
                "pin_code": pin_code,
                "city_id": str(meta["city_id"]),
                "cohort": str(meta["cohort"]),
                "zone_name": str(meta["zone_name"]),
                "lat": float(meta["lat"]),
                "lon": float(meta["lon"]),
                "forecast_hour_utc": hour_utc,
                "history_days": float(pin_history_days.get(pin_code, 0.0)),
                "event_name": ev_name,
                # Exact 30 Features
                "baseline_hourly_orders": baseline_orders,
                "ist_hour": ist_hour,
                "ist_dow": ist_dow,
                "hour_sin": float(np.sin(2.0 * np.pi * ist_hour / 24.0)),
                "hour_cos": float(np.cos(2.0 * np.pi * ist_hour / 24.0)),
                "dow_sin": float(np.sin(2.0 * np.pi * ist_dow / 7.0)),
                "dow_cos": float(np.cos(2.0 * np.pi * ist_dow / 7.0)),
                "is_weekend": 1 if ist_dow in (5, 6) else 0,
                "is_meal_peak": 1 if (12 <= ist_hour <= 14 or 19 <= ist_hour <= 22) else 0,
                "precip_mm": precip_mm,
                "precip_rolling_3h": float(rec["precip_rolling_3h"]),
                "precip_rolling_6h": float(rec["precip_rolling_6h"]),
                "precip_delta_1h": float(rec["precip_delta_1h"]),
                "is_heavy_rain": 1 if precip_mm >= 7.5 else 0,
                "temp_c": float(rec["temp_c"]),
                "apparent_temp_c": float(rec["apparent_temp_c"]),
                "temp_delta_2h": float(rec["temp_delta_2h"]),
                "temp_anomaly_city_c": float(rec["temp_anomaly_city_c"]),
                "humidity_pct": float(rec["humidity_pct"]),
                "wind_kmh": float(rec["wind_kmh"]),
                "pm25_ugm3": float(rec["pm25_ugm3"]),
                "us_aqi": us_aqi,
                "is_severe_aqi": 1 if us_aqi >= 200.0 else 0,
                "event_intensity": float(ev_intensity),
                "is_cricket_window": 1 if (ev_category == "CRICKET_MATCH" and ev_intensity > 0.0) else 0,
                "is_festival_day": 1 if (ev_category == "FESTIVAL" and ev_intensity > 0.0) else 0,
                "orders_lag_24h": float(resolved_24h),
                "orders_lag_168h": float(resolved_168h),
            }
        )

    out_df = pd.DataFrame(rows).sort_values(["forecast_hour_utc", "pin_code"]).reset_index(drop=True)
    return out_df, city_neutral_medians, pin_history_days


def load_inference_context(
    start_hour_utc: datetime | None = None,
    horizon_hours: int = 24,
    config: dict[str, Any] | None = None,
) -> tuple[pd.DataFrame, dict[str, dict[str, float]], dict[str, float]]:
    """Read Iceberg Silver history, latest Bronze forecasts, and events to build the 24h scoring matrix."""
    cfg = config or get_storage_and_olap_config()
    catalog = load_iceberg_catalog(cfg)
    pincodes = load_pincodes_raw()

    start_dt = (start_hour_utc or datetime.now(UTC)).astimezone(UTC).replace(
        minute=0, second=0, microsecond=0
    )

    silver_df = catalog.load_table(SILVER_TABLE).scan(
        selected_fields=(
            "pin_code",
            "city_id",
            "hour_utc",
            "temp_c",
            "apparent_temp_c",
            "precip_mm",
            "humidity_pct",
            "wind_kmh",
            "pm25_ugm3",
            "us_aqi",
            "order_count",
        ),
    ).to_pandas()

    weather_fc_df = catalog.load_table(BRONZE_WEATHER_TABLE).scan(
        row_filter="is_forecast == True",
        selected_fields=(
            "pin_code",
            "city_id",
            "event_ts_utc",
            "ingested_at_utc",
            "forecast_issued_at_utc",
            "temp_c",
            "apparent_temp_c",
            "precip_mm",
            "humidity_pct",
            "wind_kmh",
            "pm25_ugm3",
            "us_aqi",
        ),
    ).to_pandas()

    events_df = catalog.load_table(BRONZE_EVENTS_TABLE).scan().to_pandas()
    if events_df.empty:
        events_df = pd.DataFrame(load_events_calendar_raw())

    return build_inference_features_from_frames(
        pincodes=pincodes,
        silver_df=silver_df,
        weather_forecast_df=weather_fc_df,
        events_df=events_df,
        start_hour_utc=start_dt,
        horizon_hours=horizon_hours,
    )
