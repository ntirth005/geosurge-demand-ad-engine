"""Step 3.2 Forecasting Pipeline, Counterfactual SHAP, and Cold-Start Prior Contract Tests.

Covers:
1. Canonical 30-feature schema alignment & zero short-term leakage columns.
2. Counterfactual neutralizer (`X_neutral`) shock-zeroing invariants.
3. Explicit synthetic `< 14`-day Silver history fixture verifying `COLD_START_PRIOR`
   scoring and automatic handoff to `LGBM` once history reaches `>= 14` days.
4. Holdout benchmark metadata assertions (WAPE < 12.0%, Precision@Top-10% > 0.80,
   beating Seasonal Naive Baseline).
5. Live Iceberg `gold.demand_predictions` and ClickHouse `gold_demand_scores` (`720`
   scored rows = 30 pins x 24h) + valid interventional SHAP `top_drivers_json`.
"""

from __future__ import annotations

import json
import os
import socket
from datetime import UTC, datetime, timedelta
from typing import Any

import clickhouse_connect
import numpy as np
import pandas as pd
import pytest

from forecasting.features import (
    EXOGENOUS_DRIVER_GROUPS,
    FEATURE_COLUMNS,
    FEATURE_SCHEMA_HASH,
    GOLD_PREDICTIONS_TABLE,
    MODEL_DIR,
    build_counterfactual_neutral_frame,
    build_inference_features_from_frames,
    get_storage_and_olap_config,
    load_iceberg_catalog,
)
from forecasting.score import (
    load_model_bundle,
    score_features_dataframe,
)
from forecasting.train import (
    compute_precision_at_top_k,
    compute_rmse,
    compute_wape,
    train_and_evaluate,
)
from shared import load_pincodes_raw
from shared.causal_demand import compute_expected_orders, sample_hourly_orders

REQUIRE_LIVE = os.getenv("GEOSURGE_REQUIRE_LIVE_FORECASTING", "0") == "1"
VALID_DRIVER_CATEGORIES = {"RAIN", "HEAT", "AQI", "EVENT", "NONE"}


def _is_tcp_reachable(host: str, port: int, timeout: float = 1.5) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _make_synthetic_silver_rows(
    pin_cfg: dict[str, Any],
    end_hour_utc: datetime,
    hours: int,
    *,
    seed: int = 123,
) -> list[dict[str, Any]]:
    import random

    rng = random.Random(seed)
    rows: list[dict[str, Any]] = []
    pin_code = str(pin_cfg["pin_code"])
    city_id = str(pin_cfg["city_id"])
    baseline = float(pin_cfg["baseline_hourly_orders"])

    for offset in range(hours, 0, -1):
        hour_utc = end_hour_utc - timedelta(hours=offset)
        precip_mm = 12.0 if (offset % 37 == 0) else 0.0
        apparent_temp_c = 38.0 if (offset % 53 == 0) else 28.0
        us_aqi = 240 if (offset % 41 == 0) else 65
        event_intensity = 0.8 if (offset % 61 == 0) else 0.0

        expected_orders = compute_expected_orders(
            baseline_hourly_orders=baseline,
            ts_utc=hour_utc,
            precip_mm=precip_mm,
            apparent_temp_c=apparent_temp_c,
            us_aqi=us_aqi,
            event_intensity=event_intensity,
            active_ad_multiplier=1.0,
        )
        orders = sample_hourly_orders(expected_orders, rng=rng)
        rows.append(
            {
                "pin_code": pin_code,
                "city_id": city_id,
                "hour_utc": hour_utc,
                "temp_c": apparent_temp_c - 1.0,
                "apparent_temp_c": apparent_temp_c,
                "precip_mm": precip_mm,
                "humidity_pct": 68.0 if precip_mm > 0 else 58.0,
                "wind_kmh": 9.0,
                "pm25_ugm3": 95.0 if us_aqi >= 200 else 18.0,
                "us_aqi": us_aqi,
                "order_count": orders,
            }
        )
    return rows


def test_canonical_30_feature_schema_has_zero_short_term_leakage() -> None:
    assert len(FEATURE_COLUMNS) == 30
    assert len(set(FEATURE_COLUMNS)) == 30
    assert len(FEATURE_SCHEMA_HASH) == 16
    for forbidden in ("orders_lag_1h", "orders_rolling_mean_24h", "precip_prob_next_3h", "active_ad_multiplier"):
        assert forbidden not in FEATURE_COLUMNS
    assert set(EXOGENOUS_DRIVER_GROUPS).issubset(set(FEATURE_COLUMNS))


def test_counterfactual_neutral_frame_zeroes_exogenous_shocks() -> None:
    sample = pd.DataFrame(
        [
            {
                "pin_code": "560034",
                "city_id": "BLR",
                "baseline_hourly_orders": 180.0,
                "ist_hour": 20,
                "ist_dow": 5,
                "hour_sin": -0.866,
                "hour_cos": 0.5,
                "dow_sin": -0.974,
                "dow_cos": -0.222,
                "is_weekend": 1,
                "is_meal_peak": 1,
                "precip_mm": 22.5,
                "precip_rolling_3h": 38.0,
                "precip_rolling_6h": 42.0,
                "precip_delta_1h": 18.0,
                "is_heavy_rain": 1,
                "temp_c": 37.5,
                "apparent_temp_c": 41.2,
                "temp_delta_2h": 3.5,
                "temp_anomaly_city_c": 6.4,
                "humidity_pct": 92.0,
                "wind_kmh": 28.0,
                "pm25_ugm3": 165.0,
                "us_aqi": 260.0,
                "is_severe_aqi": 1,
                "event_intensity": 0.9,
                "is_cricket_window": 1,
                "is_festival_day": 0,
                "orders_lag_24h": 210.0,
                "orders_lag_168h": 195.0,
            }
        ]
    )
    medians = {"BLR": {"temp_c": 23.5, "humidity_pct": 72.0, "wind_kmh": 8.5}}
    neutral = build_counterfactual_neutral_frame(sample, medians)

    assert float(neutral.loc[0, "precip_mm"]) == 0.0
    assert float(neutral.loc[0, "precip_rolling_3h"]) == 0.0
    assert float(neutral.loc[0, "precip_rolling_6h"]) == 0.0
    assert float(neutral.loc[0, "precip_delta_1h"]) == 0.0
    assert int(neutral.loc[0, "is_heavy_rain"]) == 0
    assert float(neutral.loc[0, "temp_c"]) == 23.5
    assert float(neutral.loc[0, "apparent_temp_c"]) == 30.0
    assert float(neutral.loc[0, "temp_delta_2h"]) == 0.0
    assert float(neutral.loc[0, "temp_anomaly_city_c"]) == 0.0
    assert float(neutral.loc[0, "us_aqi"]) == 60.0
    assert float(neutral.loc[0, "pm25_ugm3"]) == 18.0
    assert int(neutral.loc[0, "is_severe_aqi"]) == 0
    assert float(neutral.loc[0, "event_intensity"]) == 0.0
    assert int(neutral.loc[0, "is_cricket_window"]) == 0
    assert int(neutral.loc[0, "is_festival_day"]) == 0
    # Non-exogenous features must stay identical
    assert float(neutral.loc[0, "orders_lag_24h"]) == 210.0
    assert float(neutral.loc[0, "orders_lag_168h"]) == 195.0
    assert int(neutral.loc[0, "ist_hour"]) == 20


def test_cold_start_prior_below_14d_and_automatic_handoff_to_lgbm() -> None:
    pincodes = load_pincodes_raw()
    blr_pin = next(p for p in pincodes if p["city_id"] == "BLR")
    bom_pin = next(p for p in pincodes if p["city_id"] == "BOM")
    subset_pins = [blr_pin, bom_pin]

    bundle = load_model_bundle()
    if bundle is None:
        # Build quick synthetic training frame if local model has not been trained yet
        hist_start = datetime(2026, 10, 1, 0, 0, tzinfo=UTC)
        synth_silver = _make_synthetic_silver_rows(blr_pin, hist_start + timedelta(hours=360), 360, seed=11)
        synth_silver += _make_synthetic_silver_rows(bom_pin, hist_start + timedelta(hours=360), 360, seed=12)
        synth_df = pd.DataFrame(synth_silver)
        fc_rows = [
            {
                "pin_code": row["pin_code"],
                "city_id": row["city_id"],
                "event_ts_utc": row["hour_utc"],
                "ingested_at_utc": row["hour_utc"],
                "forecast_issued_at_utc": row["hour_utc"],
                "temp_c": row["temp_c"],
                "apparent_temp_c": row["apparent_temp_c"],
                "precip_mm": row["precip_mm"],
                "humidity_pct": row["humidity_pct"],
                "wind_kmh": row["wind_kmh"],
                "pm25_ugm3": row["pm25_ugm3"],
                "us_aqi": row["us_aqi"],
            }
            for row in synth_silver
        ]
        feat_train, _, _ = build_inference_features_from_frames(
            subset_pins,
            synth_df,
            pd.DataFrame(fc_rows),
            pd.DataFrame(),
            start_hour_utc=hist_start + timedelta(hours=168),
            horizon_hours=192,
        )
        feat_train = feat_train.rename(columns={"forecast_hour_utc": "hour_utc"})
        feat_train["organic_target_orders"] = [
            float(r["order_count"]) for r in synth_silver[168:360] + synth_silver[168 + 360 :]
        ]
        bundle, _ = train_and_evaluate(
            feat_train,
            model_version="synthetic-test-v1",
            params_override={"n_estimators": 40, "num_leaves": 15, "min_child_samples": 10},
        )

    start_hour = datetime(2026, 12, 2, 14, 0, tzinfo=UTC)  # 19:30 IST dinner peak

    # Pin BLR has ONLY 10 days (240h < 14d), Pin BOM has 15 days (360h >= 14d)
    silver_rows = _make_synthetic_silver_rows(blr_pin, start_hour, hours=10 * 24, seed=21)
    silver_rows += _make_synthetic_silver_rows(bom_pin, start_hour, hours=15 * 24, seed=22)
    silver_df = pd.DataFrame(silver_rows)

    fc_rows = []
    for h in range(24):
        ts = start_hour + timedelta(hours=h)
        # Hour 0 has heavy monsoon storm in BLR and severe AQI in BOM
        fc_rows.append(
            {
                "pin_code": blr_pin["pin_code"],
                "city_id": "BLR",
                "event_ts_utc": ts,
                "ingested_at_utc": start_hour,
                "forecast_issued_at_utc": start_hour,
                "temp_c": 23.0,
                "apparent_temp_c": 24.0,
                "precip_mm": 22.0 if h == 0 else 0.0,
                "humidity_pct": 92.0 if h == 0 else 68.0,
                "wind_kmh": 14.0,
                "pm25_ugm3": 20.0,
                "us_aqi": 65,
            }
        )
        fc_rows.append(
            {
                "pin_code": bom_pin["pin_code"],
                "city_id": "BOM",
                "event_ts_utc": ts,
                "ingested_at_utc": start_hour,
                "forecast_issued_at_utc": start_hour,
                "temp_c": 34.0 if h == 0 else 28.0,
                "apparent_temp_c": 38.5 if h == 0 else 29.0,
                "precip_mm": 14.0 if h == 0 else 0.0,
                "humidity_pct": 85.0,
                "wind_kmh": 12.0,
                "pm25_ugm3": 140.0 if h == 0 else 22.0,
                "us_aqi": 235 if h == 0 else 70,
            }
        )
    weather_fc_df = pd.DataFrame(fc_rows)

    features_df, medians, history_days = build_inference_features_from_frames(
        pincodes=subset_pins,
        silver_df=silver_df,
        weather_forecast_df=weather_fc_df,
        events_df=pd.DataFrame(),
        start_hour_utc=start_hour,
        horizon_hours=24,
    )
    assert history_days[blr_pin["pin_code"]] == pytest.approx(10.0)
    assert history_days[bom_pin["pin_code"]] == pytest.approx(15.0)

    scored = score_features_dataframe(
        features_df,
        bundle=bundle,
        city_neutral_medians=medians,
        cold_start_min_days=14,
    )
    assert len(scored) == 48

    blr_rows = scored[scored["pin_code"] == blr_pin["pin_code"]].sort_values("forecast_hour_utc")
    bom_rows = scored[scored["pin_code"] == bom_pin["pin_code"]].sort_values("forecast_hour_utc")

    assert set(blr_rows["scoring_mode"].unique()) == {"COLD_START_PRIOR"}
    assert set(blr_rows["model_version"].unique()) == {"cold_start_prior_v1"}
    assert set(bom_rows["scoring_mode"].unique()) == {"LGBM"}
    assert set(bom_rows["model_version"].unique()) == {bundle["model_version"]}

    # Verify Cold-Start Prior storm hour produces valid uplift, spike score, and RAIN attribution
    storm_row = blr_rows.iloc[0]
    assert storm_row["predicted_orders"] > storm_row["counterfactual_baseline_orders"]
    assert 0.0 < storm_row["spike_score"] <= 100.0
    assert storm_row["primary_driver_category"] == "RAIN"
    drivers = json.loads(storm_row["top_drivers_json"])
    assert len(drivers) >= 1
    assert {"driver", "feature", "category", "impact_orders"}.issubset(drivers[0].keys())

    # Verify automatic handoff to LGBM once BLR accumulates >= 14 days (336 hours)
    silver_14d = pd.DataFrame(
        _make_synthetic_silver_rows(blr_pin, start_hour, hours=14 * 24, seed=21)
        + _make_synthetic_silver_rows(bom_pin, start_hour, hours=15 * 24, seed=22)
    )
    features_14d, medians_14d, history_14d = build_inference_features_from_frames(
        pincodes=subset_pins,
        silver_df=silver_14d,
        weather_forecast_df=weather_fc_df,
        events_df=pd.DataFrame(),
        start_hour_utc=start_hour,
        horizon_hours=24,
    )
    assert history_14d[blr_pin["pin_code"]] == pytest.approx(14.0)
    scored_14d = score_features_dataframe(
        features_14d,
        bundle=bundle,
        city_neutral_medians=medians_14d,
        cold_start_min_days=14,
    )
    assert set(scored_14d["scoring_mode"].unique()) == {"LGBM"}


def test_metric_helpers_match_definitions() -> None:
    y_true = np.array([100.0, 200.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 500.0])
    y_pred = np.array([100.0, 200.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 460.0])
    assert compute_wape(y_true, y_pred) == pytest.approx(40.0 / 1500.0 * 100.0)
    assert compute_rmse(y_true, y_pred) == pytest.approx(np.sqrt(1600.0 / 10.0))
    assert compute_precision_at_top_k(y_true, y_pred, 0.10) == pytest.approx(1.0)


def test_live_holdout_benchmarks_exceed_targets() -> None:
    meta_path = MODEL_DIR / "metadata.json"
    if not meta_path.exists():
        if REQUIRE_LIVE:
            pytest.fail(f"Expected trained model metadata at {meta_path}")
        pytest.skip(f"{meta_path} not present; run `python -m forecasting.train` first")

    metadata = json.loads(meta_path.read_text(encoding="utf-8"))
    metrics = metadata["metrics"]

    assert metadata["feature_schema_hash"] == FEATURE_SCHEMA_HASH
    assert len(metadata["feature_columns"]) == 30
    assert metrics["lgbm_wape_pct"] < 12.0
    assert metrics["lgbm_precision_at_top_10pct"] > 0.80
    assert metrics["lgbm_wape_pct"] < metrics["seasonal_naive_wape_pct"]
    assert metrics["lgbm_rmse"] < metrics["seasonal_naive_rmse"]
    assert metrics["lgbm_precision_at_top_10pct"] > metrics["seasonal_naive_precision_at_top_10pct"]


def test_live_iceberg_and_clickhouse_scored_predictions() -> None:
    cfg = get_storage_and_olap_config()
    iceberg_host = cfg["iceberg_rest_uri"].split("//")[-1].split(":")[0]
    iceberg_port = int(cfg["iceberg_rest_uri"].split(":")[-1].split("/")[0])

    if not (
        _is_tcp_reachable(iceberg_host, iceberg_port)
        and _is_tcp_reachable(cfg["clickhouse_host"], cfg["clickhouse_port"])
    ):
        if REQUIRE_LIVE:
            pytest.fail("Live Iceberg REST or ClickHouse is unreachable")
        pytest.skip("Live Iceberg REST / ClickHouse not running")

    catalog = load_iceberg_catalog(cfg)
    iceberg_df = catalog.load_table(GOLD_PREDICTIONS_TABLE).scan().to_pandas()
    assert len(iceberg_df) >= 720
    assert iceberg_df["predicted_orders"].isna().sum() == 0
    assert iceberg_df["counterfactual_baseline_orders"].isna().sum() == 0
    assert iceberg_df["spike_score"].isna().sum() == 0
    assert set(iceberg_df["scoring_mode"].unique()).issubset({"LGBM", "COLD_START_PRIOR"})
    assert set(iceberg_df["primary_driver_category"].unique()).issubset(VALID_DRIVER_CATEGORIES)

    ch = clickhouse_connect.get_client(
        host=cfg["clickhouse_host"],
        port=cfg["clickhouse_port"],
        database=cfg["clickhouse_db"],
        username=cfg["clickhouse_user"],
        password=cfg["clickhouse_password"],
    )
    try:
        counts = ch.query(
            """
            SELECT
                count() AS total_rows,
                uniqExact((pin_code, forecast_hour_utc)) AS uniq_keys,
                countIf(startsWith(model_version, 'lgbm-')) AS lgbm_rows,
                countIf(length(top_drivers_json) >= 2) AS valid_json_rows
            FROM gold_demand_scores FINAL
            WHERE startsWith(model_version, 'lgbm-')
            """
        ).first_row
        assert counts[0] >= 720
        assert counts[1] >= 720
        assert counts[2] >= 720
        assert counts[3] == counts[2]

        sample_rows = ch.query(
            """
            SELECT primary_driver_category, top_drivers_json, spike_score, recommended_multiplier
            FROM gold_demand_scores FINAL
            WHERE startsWith(model_version, 'lgbm-')
            ORDER BY spike_score DESC
            LIMIT 25
            """
        ).result_rows
        for primary_cat, drivers_json, spike_score, rec_mult in sample_rows:
            assert primary_cat in VALID_DRIVER_CATEGORIES
            parsed = json.loads(drivers_json)
            assert isinstance(parsed, list)
            if spike_score >= 20.0:
                assert primary_cat != "NONE"
                assert len(parsed) >= 1
                assert {"driver", "feature", "category", "impact_orders"}.issubset(parsed[0].keys())
            assert 0.0 <= spike_score <= 100.0
            assert 1.0 <= rec_mult <= 2.5
    finally:
        ch.close()
