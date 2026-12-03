"""Cloud-Lite (Path B) external Open-Meteo poller & PostgreSQL analytical mirror seeder."""

from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
from sqlalchemy import create_engine, text

from shared import load_pincodes_raw
from shared.causal_demand import compute_cold_start_prior

logger = logging.getLogger("geosurge.scripts.cloud_lite_seed")

WEATHER_FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
AQI_FORECAST_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"


def fetch_batched_open_meteo_24h(pins: list[dict[str, Any]]) -> tuple[dict[str, Any], dict[str, Any]]:
    """Fetch 24h Weather & AQI forecasts for all 30 pins in 1 Weather + 1 AQI HTTP call."""
    lats = ",".join(f"{float(p['lat']):.4f}" for p in pins)
    lons = ",".join(f"{float(p['lon']):.4f}" for p in pins)

    with httpx.Client(timeout=20.0) as client:
        w_resp = client.get(
            WEATHER_FORECAST_URL,
            params={
                "latitude": lats,
                "longitude": lons,
                "hourly": "temperature_2m,apparent_temperature,precipitation,relative_humidity_2m,wind_speed_10m",
                "forecast_days": 2,
                "timezone": "UTC",
            },
        )
        w_resp.raise_for_status()
        a_resp = client.get(
            AQI_FORECAST_URL,
            params={
                "latitude": lats,
                "longitude": lons,
                "hourly": "pm2_5,us_aqi",
                "forecast_days": 2,
                "timezone": "UTC",
            },
        )
        a_resp.raise_for_status()

    w_json = w_resp.json()
    a_json = a_resp.json()
    w_list = w_json if isinstance(w_json, list) else [w_json]
    a_list = a_json if isinstance(a_json, list) else [a_json]
    return (
        {pins[i]["pin_code"]: w_list[i] for i in range(len(pins))},
        {pins[i]["pin_code"]: a_list[i] for i in range(len(pins))},
    )


def build_cloud_lite_score_rows(
    pins: list[dict[str, Any]],
    *,
    horizon_hours: int = 24,
    now_utc: datetime | None = None,
    weather_by_pin: dict[str, Any] | None = None,
    aqi_by_pin: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Build 30 x horizon_hours score rows using real Open-Meteo data + Cold-Start Prior."""
    now = now_utc or datetime.now(timezone.utc)
    start_hour = now.replace(minute=0, second=0, microsecond=0)
    rows: list[dict[str, Any]] = []

    for pin_meta in pins:
        pin = str(pin_meta["pin_code"])
        w_hourly = (weather_by_pin or {}).get(pin, {}).get("hourly", {})
        a_hourly = (aqi_by_pin or {}).get(pin, {}).get("hourly", {})

        w_times = w_hourly.get("time", [])
        w_idx_by_ts = {t: idx for idx, t in enumerate(w_times)}
        a_times = a_hourly.get("time", [])
        a_idx_by_ts = {t: idx for idx, t in enumerate(a_times)}

        for h in range(horizon_hours):
            f_dt = start_hour + timedelta(hours=h)
            key = f_dt.strftime("%Y-%m-%dT%H:00")
            wi = w_idx_by_ts.get(key)
            ai = a_idx_by_ts.get(key)

            temp_c = float(w_hourly["temperature_2m"][wi]) if wi is not None else 28.0
            app_temp_c = float(w_hourly["apparent_temperature"][wi]) if wi is not None else temp_c
            precip_mm = float(w_hourly["precipitation"][wi] or 0.0) if wi is not None else 0.0
            us_aqi = int(a_hourly["us_aqi"][ai] or 60) if ai is not None else 60

            prior = compute_cold_start_prior(
                baseline_hourly_orders=float(pin_meta["baseline_hourly_orders"]),
                ts_utc=f_dt,
                precip_mm=precip_mm,
                apparent_temp_c=app_temp_c,
                us_aqi=us_aqi,
                event_intensity=0.0,
            )
            drivers = [
                {
                    "feature": str(d["feature"]),
                    "shap_impact": float(d["impact_orders"]),
                    "value": precip_mm if d["feature"] == "precip_mm" else app_temp_c,
                }
                for d in prior.top_drivers
            ]
            rows.append(
                {
                    "city_id": str(pin_meta["city_id"]),
                    "pin_code": pin,
                    "zone_name": str(pin_meta["zone_name"]),
                    "lat": float(pin_meta["lat"]),
                    "lon": float(pin_meta["lon"]),
                    "cohort": str(pin_meta["cohort"]),
                    "forecast_hour_utc": f_dt,
                    "temp_c": temp_c,
                    "precip_mm": precip_mm,
                    "us_aqi": us_aqi,
                    "event_intensity": 0.0,
                    "predicted_orders": round(prior.predicted_orders, 2),
                    "counterfactual_baseline_orders": round(prior.counterfactual_baseline_orders, 2),
                    "exogenous_lift_pct": round(prior.exogenous_lift_pct, 2),
                    "spike_score": round(prior.spike_score, 2),
                    "recommended_multiplier": round(prior.recommended_multiplier, 2),
                    "primary_driver": prior.primary_driver,
                    "primary_driver_category": prior.primary_driver_category,
                    "top_drivers_json": json.dumps(drivers),
                    "scoring_mode": prior.scoring_mode,
                    "model_version": prior.model_version,
                    "scored_at_utc": now,
                }
            )
    return rows


def upsert_cloud_lite_scores(database_url: str, rows: list[dict[str, Any]]) -> int:
    """Upsert scored rows into PostgreSQL `olap_gold_demand_scores`."""
    sync_url = database_url.replace("postgres://", "postgresql://", 1).replace("+asyncpg", "+psycopg2")
    engine = create_engine(sync_url)
    try:
        sql_path = Path(__file__).resolve().parent.parent / "infra" / "postgres" / "02_cloud_lite_olap.sql"
        with engine.begin() as conn:
            for stmt in sql_path.read_text(encoding="utf-8").split(";"):
                cleaned = stmt.strip()
                if cleaned:
                    conn.execute(text(cleaned))

            upsert_stmt = text(
                """
                INSERT INTO olap_gold_demand_scores (
                    city_id, pin_code, zone_name, lat, lon, cohort, forecast_hour_utc,
                    temp_c, precip_mm, us_aqi, event_intensity, predicted_orders,
                    counterfactual_baseline_orders, exogenous_lift_pct, spike_score,
                    recommended_multiplier, primary_driver, primary_driver_category,
                    top_drivers_json, scoring_mode, model_version, scored_at_utc
                ) VALUES (
                    :city_id, :pin_code, :zone_name, :lat, :lon, :cohort, :forecast_hour_utc,
                    :temp_c, :precip_mm, :us_aqi, :event_intensity, :predicted_orders,
                    :counterfactual_baseline_orders, :exogenous_lift_pct, :spike_score,
                    :recommended_multiplier, :primary_driver, :primary_driver_category,
                    :top_drivers_json, :scoring_mode, :model_version, :scored_at_utc
                )
                ON CONFLICT (city_id, pin_code, forecast_hour_utc)
                DO UPDATE SET
                    temp_c = EXCLUDED.temp_c,
                    precip_mm = EXCLUDED.precip_mm,
                    us_aqi = EXCLUDED.us_aqi,
                    predicted_orders = EXCLUDED.predicted_orders,
                    counterfactual_baseline_orders = EXCLUDED.counterfactual_baseline_orders,
                    exogenous_lift_pct = EXCLUDED.exogenous_lift_pct,
                    spike_score = EXCLUDED.spike_score,
                    recommended_multiplier = EXCLUDED.recommended_multiplier,
                    primary_driver = EXCLUDED.primary_driver,
                    primary_driver_category = EXCLUDED.primary_driver_category,
                    top_drivers_json = EXCLUDED.top_drivers_json,
                    scoring_mode = EXCLUDED.scoring_mode,
                    model_version = EXCLUDED.model_version,
                    scored_at_utc = EXCLUDED.scored_at_utc
                """
            )
            conn.execute(upsert_stmt, rows)
    finally:
        engine.dispose()
    return len(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="Cloud-Lite 3-Hourly Score Refresh")
    parser.add_argument("--horizon-hours", type=int, default=24)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    pins = load_pincodes_raw()
    weather_by_pin, aqi_by_pin = fetch_batched_open_meteo_24h(pins)
    rows = build_cloud_lite_score_rows(
        pins,
        horizon_hours=args.horizon_hours,
        weather_by_pin=weather_by_pin,
        aqi_by_pin=aqi_by_pin,
    )

    if args.dry_run:
        print(json.dumps({"scored_rows": len(rows), "sample": rows[0]}, indent=2, default=str))
        return

    db_url = os.environ["DATABASE_URL"]
    upserted = upsert_cloud_lite_scores(db_url, rows)
    logger.info("Upserted %d Cloud-Lite demand score rows into Postgres", upserted)

    engine_url = os.getenv("ENGINE_URL", "").strip()
    token = os.getenv("INTERNAL_SERVICE_TOKEN", "").strip()
    if engine_url and token:
        with httpx.Client(timeout=20.0) as client:
            resp = client.post(
                f"{engine_url.rstrip('/')}/internal/evaluate-now",
                headers={"X-Internal-Token": token},
            )
            resp.raise_for_status()
            logger.info("Triggered Cloud-Lite evaluation: %s", resp.json())


if __name__ == "__main__":
    main()
