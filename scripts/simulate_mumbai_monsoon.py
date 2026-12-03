"""One-command E2E Mumbai Monsoon storm demo & chaos harness (Step 4.3)."""

from __future__ import annotations

import argparse
import json
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

import httpx

from shared import load_pincodes_by_code, load_pincodes_raw
from shared.causal_demand import (
    ad_conversion_lift,
    compute_demand_factors,
    compute_recommended_multiplier,
    compute_spike_score,
)

IST_ZONE = ZoneInfo("Asia/Kolkata")


def build_storm_score_row(
    pin_meta: dict[str, Any],
    *,
    rain_mm: float,
    forecast_hour_utc: datetime,
    scored_at_utc: datetime,
) -> dict[str, Any]:
    """Synthesize a causal storm demand score row matching `gold_demand_scores` schema."""
    factors = compute_demand_factors(
        baseline_hourly_orders=float(pin_meta["baseline_hourly_orders"]),
        ts_utc=forecast_hour_utc,
        precip_mm=rain_mm,
        apparent_temp_c=27.5,
        us_aqi=65,
        event_intensity=0.0,
    )
    y_base = factors.baseline_orders
    y_pred = factors.expected_orders
    lift_pct, spike = compute_spike_score(y_pred, y_base)
    mult = compute_recommended_multiplier(spike)
    drivers = [
        {"feature": "precip_mm", "shap_impact": round(y_pred - y_base, 2), "value": rain_mm},
        {"feature": "precip_rolling_3h", "shap_impact": round((y_pred - y_base) * 0.45, 2), "value": round(rain_mm * 2.1, 2)},
        {"feature": "humidity_pct", "shap_impact": 4.2, "value": 94.0},
    ]
    return {
        "city_id": str(pin_meta["city_id"]),
        "pin_code": str(pin_meta["pin_code"]),
        "zone_name": str(pin_meta["zone_name"]),
        "lat": float(pin_meta["lat"]),
        "lon": float(pin_meta["lon"]),
        "cohort": str(pin_meta["cohort"]),
        "forecast_hour_utc": forecast_hour_utc,
        "temp_c": 25.0,
        "precip_mm": float(rain_mm),
        "us_aqi": 65,
        "event_intensity": 0.0,
        "predicted_orders": round(y_pred, 2),
        "counterfactual_baseline_orders": round(y_base, 2),
        "exogenous_lift_pct": round(lift_pct, 2),
        "spike_score": round(spike, 2),
        "recommended_multiplier": round(mult, 2),
        "primary_driver": f"Heavy Rainfall ({rain_mm:.1f} mm/hr)",
        "primary_driver_category": "RAIN",
        "top_drivers_json": json.dumps(drivers),
        "scoring_mode": "LGBM",
        "model_version": "monsoon_demo_v1",
        "scored_at_utc": scored_at_utc,
    }


def _publish_kafka_storm_weather(
    pins: list[dict[str, Any]],
    *,
    rain_mm: float,
    now_utc: datetime,
    bootstrap_servers: str,
) -> int:
    try:
        from confluent_kafka import Producer
        from shared.schemas import WeatherEvent

        producer = Producer({"bootstrap.servers": bootstrap_servers})
        for p in pins:
            evt = WeatherEvent(
                event_ts_utc=now_utc.replace(minute=0, second=0, microsecond=0),
                ingested_at_utc=now_utc,
                pin_code=str(p["pin_code"]),
                city_id=str(p["city_id"]),
                temp_c=25.0,
                apparent_temp_c=27.5,
                precip_mm=float(rain_mm),
                rain_mm=float(rain_mm),
                humidity_pct=94.0,
                wind_kmh=26.0,
                weather_code=65,
                pm25_ugm3=18.0,
                us_aqi=65,
                is_forecast=False,
                source="monsoon-demo",
            )
            producer.produce(
                "weather.raw.hourly",
                key=evt.pin_code.encode("utf-8"),
                value=evt.model_dump_json().encode("utf-8"),
            )
        producer.flush(3.0)
        return len(pins)
    except Exception:
        return 0


def _write_clickhouse_storm_scores_and_cohort(
    score_rows: list[dict[str, Any]],
    *,
    cohort_burst: bool,
    rain_mm: float,
    now_utc: datetime,
) -> None:
    import clickhouse_connect

    client = clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
        database=os.getenv("CLICKHOUSE_DB", "geosurge_olap"),
        username=os.getenv("CLICKHOUSE_USER", "geosurge"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "geosurge_dev"),
    )
    try:
        ch_cols = [
            "city_id", "pin_code", "zone_name", "lat", "lon", "cohort",
            "forecast_hour_utc", "temp_c", "precip_mm", "us_aqi", "event_intensity",
            "predicted_orders", "counterfactual_baseline_orders", "exogenous_lift_pct",
            "spike_score", "recommended_multiplier", "primary_driver",
            "primary_driver_category", "top_drivers_json", "scoring_mode",
            "model_version", "scored_at_utc",
        ]
        client.insert(
            "gold_demand_scores",
            [[r[c] for c in ch_cols] for r in score_rows],
            column_names=ch_cols,
        )

        if cohort_burst:
            bom_pins = [p for p in load_pincodes_raw() if p["city_id"] == "BOM"]
            actual_rows = []
            spend_rows = []
            hour_floor = now_utc.replace(minute=0, second=0, microsecond=0)
            for h_back in range(1, 25):
                h_dt = hour_floor - timedelta(hours=h_back)
                ist_dt = h_dt.astimezone(IST_ZONE)
                for idx, p in enumerate(bom_pins):
                    is_treat = p["cohort"] == "TREATMENT"
                    factors = compute_demand_factors(
                        baseline_hourly_orders=float(p["baseline_hourly_orders"]),
                        ts_utc=h_dt,
                        precip_mm=rain_mm if is_treat else 4.0,
                        apparent_temp_c=27.5,
                        us_aqi=65,
                        event_intensity=0.0,
                    )
                    mult = 1.85 if is_treat else 1.0
                    # Add slight pin-level variance so Welch's t-test has non-zero variance
                    pin_jitter = 0.96 + (idx % 5) * 0.02
                    orders = max(1, int(round(factors.expected_orders * ad_conversion_lift(mult) * pin_jitter)))
                    gmv = round(orders * float(p["avg_order_value_inr"]), 2)
                    actual_rows.append(
                        ["BOM", p["pin_code"], p["cohort"], h_dt, orders, gmv, mult, now_utc]
                    )
                    if is_treat:
                        delta_spend = round((5000.0 / 24.0) * (mult - 1.0) * 2.0, 2)
                        spend_rows.append(["BOM", p["pin_code"], "TREATMENT", h_dt, delta_spend, mult, now_utc])

            client.insert(
                "hourly_actuals",
                actual_rows,
                column_names=[
                    "city_id", "pin_code", "cohort", "hour_utc",
                    "actual_orders", "actual_gmv_inr", "avg_active_multiplier", "updated_at_utc",
                ],
            )
            if spend_rows:
                client.insert(
                    "hourly_ad_spend",
                    spend_rows,
                    column_names=[
                        "city_id", "pin_code", "cohort", "hour_utc",
                        "ad_spend_inr", "active_multiplier", "updated_at_utc",
                    ],
                )
    finally:
        client.close()


def run_monsoon_demo(
    *,
    pin_code: str = "400053",
    control_pair: str = "400058",
    rain_mm: float = 24.5,
    cohort_burst: bool = False,
    engine_url: str | None = None,
    internal_token: str | None = None,
) -> dict[str, Any]:
    """Execute end-to-end Mumbai Monsoon storm simulation against a live GeoSurge stack."""
    started = time.perf_counter()
    now_utc = datetime.now(timezone.utc)
    hour_floor = now_utc.replace(minute=0, second=0, microsecond=0)
    by_code = load_pincodes_by_code()

    target_pins = (
        [p for p in load_pincodes_raw() if p["city_id"] == "BOM"]
        if cohort_burst
        else [by_code[pin_code], by_code[control_pair]]
    )
    score_rows = [
        build_storm_score_row(p, rain_mm=rain_mm, forecast_hour_utc=hour_floor, scored_at_utc=now_utc)
        for p in target_pins
    ]

    kafka_published = _publish_kafka_storm_weather(
        target_pins,
        rain_mm=rain_mm,
        now_utc=now_utc,
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
    )
    _write_clickhouse_storm_scores_and_cohort(
        score_rows, cohort_burst=cohort_burst, rain_mm=rain_mm, now_utc=now_utc
    )

    base_url = (engine_url or os.getenv("ENGINE_URL", "http://localhost:8000")).rstrip("/")
    token = internal_token or os.getenv("INTERNAL_SERVICE_TOKEN", "dev-internal-token-change-me")

    with httpx.Client(timeout=20.0) as client:
        eval_resp = client.post(
            f"{base_url}/internal/evaluate-now",
            headers={"X-Internal-Token": token},
        )
        eval_resp.raise_for_status()
        eval_summary = eval_resp.json()

        spikes_resp = client.get(f"{base_url}/api/v1/spikes/live", params={"city_id": "BOM"})
        spikes_resp.raise_for_status()
        spikes = {item["pin_code"]: item for item in spikes_resp.json()["items"]}

        campaigns_resp = client.get(f"{base_url}/api/v1/webhooks/sandbox-campaigns")
        campaigns_resp.raise_for_status()
        campaigns = {c["campaign_key"]: c for c in campaigns_resp.json()["campaigns"]}

        inc_resp = client.get(f"{base_url}/api/v1/analytics/incrementality", params={"city_id": "BOM", "window_days": 7})
        inc_resp.raise_for_status()
        incrementality = inc_resp.json()

    elapsed_sec = round(time.perf_counter() - started, 3)
    return {
        "elapsed_sec": elapsed_sec,
        "kafka_weather_events_published": kafka_published,
        "evaluation": eval_summary,
        "treatment_pin": spikes.get(pin_code),
        "control_pin": spikes.get(control_pair),
        "meta_sandbox": campaigns.get(f"META:{pin_code}"),
        "google_sandbox": campaigns.get(f"GOOGLE:{pin_code}"),
        "incrementality_bom": incrementality,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="GeoSurge End-to-End Mumbai Monsoon Demo Harness")
    parser.add_argument("--pin-code", type=str, default="400053", help="Treatment pin code (default: 400053 Andheri West)")
    parser.add_argument("--control-pair", type=str, default="400058", help="Control pair pin code (default: 400058 Andheri East)")
    parser.add_argument("--rain-mm", type=float, default=24.5, help="Simulated rainfall intensity (mm/hr)")
    parser.add_argument("--cohort-burst", action="store_true", help="Burst all 10 Mumbai pins + 24h BOM actuals for Welch's t-test")
    args = parser.parse_args()

    result = run_monsoon_demo(
        pin_code=args.pin_code,
        control_pair=args.control_pair,
        rain_mm=args.rain_mm,
        cohort_burst=args.cohort_burst,
    )
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()
