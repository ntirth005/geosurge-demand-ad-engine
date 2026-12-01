"""90-day real Open-Meteo Archive backfill & causal POS dataset builder (Step 3.1).

CLI:
  python -m forecasting.backfill --days 90

Design guarantees:
  1. Guardrail #4 (Batched Quota Discipline): Fetches archived weather (`archive-api.open-meteo.com`)
     and air quality (`air-quality-api.open-meteo.com`) across all 30 Indian metro pin codes in
     1 batched HTTP call per API (2 HTTP calls total), covering `days * 24 + 168` UTC hours so
     Day-1 of the 90-day Gold training window has complete 7-day (`168h`) lag and city-temperature
     anomaly history.
  2. Guardrail #2 (UTC Storage, IST Features): All Open-Meteo lookups and Silver/Gold keys use UTC;
     time-of-day seasonality, heat windows, and Gold time features convert explicitly to `Asia/Kolkata`.
  3. Causal Parity & Geo-Holdout Power: Calls `shared.causal_demand.compute_demand_factors` and
     `sample_hourly_orders` directly. `CONTROL` pins strictly keep `avg_active_multiplier = 1.0`
     (Guardrail #8), while `TREATMENT` pins simulate realistic historical ad-boost episodes
     (`1.35x–2.25x`) during high exogenous-lift hours so Step 3.2 tests de-boosted counterfactual
     training and Step 4.3 geo-holdout analytics have realistic power.
  4. Idempotent Iceberg Writes: Writes conformed Silver rows via `.localCheckpoint(eager=True)` +
     `MERGE INTO geosurge_lake.silver.spatiotemporal_hourly`, then delegates to
     `lakehouse.batch_medallion_silver_gold.merge_silver_to_gold` so Silver -> Gold feature logic
     remains single-source-of-truth.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import random
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Any

from lakehouse.batch_medallion_silver_gold import (
    LAG_HISTORY_HOURS,
    SILVER_TABLE,
    _parse_utc_hour,
    merge_silver_to_gold,
    sync_silver_actuals_to_clickhouse,
)
from lakehouse.spark_session import build_spark_session, init_iceberg_tables
from shared import load_events_calendar_raw, load_pincodes_raw
from shared.causal_demand import (
    compute_demand_factors,
    compute_recommended_multiplier,
    compute_spike_score,
    sample_hourly_orders,
)

logger = logging.getLogger("geosurge.forecasting.backfill")

OPEN_METEO_ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
OPEN_METEO_AQI_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"


def _safe_float(val: Any, default: float) -> float:
    if val is None:
        return default
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


def _safe_int(val: Any, default: int) -> int:
    if val is None:
        return default
    try:
        return int(round(float(val)))
    except (TypeError, ValueError):
        return default


def _parse_iso_utc(raw_ts: str) -> datetime:
    cleaned = raw_ts.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    dt = datetime.fromisoformat(cleaned)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.replace(minute=0, second=0, microsecond=0)


def _fetch_json_with_retries(url: str, timeout_s: float = 45.0, max_retries: int = 3) -> Any:
    last_exc: Exception | None = None
    for attempt in range(1, max_retries + 1):
        try:
            req = urllib.request.Request(
                url,
                headers={"User-Agent": "GeoSurge-Backfill/1.0 (+https://github.com/geosurge)"},
            )
            with urllib.request.urlopen(req, timeout=timeout_s) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except Exception as exc:
            last_exc = exc
            if attempt >= max_retries:
                break
            sleep_s = min(2.0 * attempt, 6.0)
            logger.warning("HTTP retry %d/%d for %s failed (%s); sleeping %.1fs", attempt, max_retries, url.split("?")[0], exc, sleep_s)
            time.sleep(sleep_s)
    assert last_exc is not None
    raise last_exc


def fetch_batched_historical_weather_and_aqi(
    pincodes: list[dict[str, Any]],
    start_hour_utc: datetime,
    end_hour_utc: datetime,
    *,
    archive_url: str = OPEN_METEO_ARCHIVE_URL,
    aqi_url: str = OPEN_METEO_AQI_URL,
) -> tuple[dict[tuple[str, datetime], dict[str, Any]], dict[str, int]]:
    """Fetch 30-pin historical weather & AQI in 1 batched HTTP call per endpoint (Guardrail #4)."""
    start_date = start_hour_utc.date().isoformat()
    end_date = end_hour_utc.date().isoformat()
    latitudes = ",".join(f"{float(p['lat']):.4f}" for p in pincodes)
    longitudes = ",".join(f"{float(p['lon']):.4f}" for p in pincodes)

    weather_params = urllib.parse.urlencode(
        {
            "latitude": latitudes,
            "longitude": longitudes,
            "start_date": start_date,
            "end_date": end_date,
            "hourly": "temperature_2m,apparent_temperature,precipitation,relative_humidity_2m,wind_speed_10m",
            "timezone": "UTC",
        }
    )
    aqi_params = urllib.parse.urlencode(
        {
            "latitude": latitudes,
            "longitude": longitudes,
            "start_date": start_date,
            "end_date": end_date,
            "hourly": "pm2_5,us_aqi",
            "timezone": "UTC",
        }
    )

    weather_resp = _fetch_json_with_retries(f"{archive_url}?{weather_params}")
    aqi_resp = _fetch_json_with_retries(f"{aqi_url}?{aqi_params}")

    weather_items = weather_resp if isinstance(weather_resp, list) else [weather_resp]
    aqi_items = aqi_resp if isinstance(aqi_resp, list) else [aqi_resp]
    if len(weather_items) != len(pincodes) or len(aqi_items) != len(pincodes):
        raise ValueError(
            f"Expected {len(pincodes)} batched location items, got weather={len(weather_items)}, aqi={len(aqi_items)}"
        )

    series_map: dict[tuple[str, datetime], dict[str, Any]] = {}
    null_weather_hours = 0
    null_aqi_hours = 0

    for pin, w_obj, a_obj in zip(pincodes, weather_items, aqi_items, strict=True):
        pin_code = str(pin["pin_code"])
        w_hourly = w_obj.get("hourly") or {}
        a_hourly = a_obj.get("hourly") or {}
        w_times: list[str] = w_hourly.get("time") or []
        a_times: list[str] = a_hourly.get("time") or []

        temps = w_hourly.get("temperature_2m") or []
        app_temps = w_hourly.get("apparent_temperature") or []
        precips = w_hourly.get("precipitation") or []
        hums = w_hourly.get("relative_humidity_2m") or []
        winds = w_hourly.get("wind_speed_10m") or []

        pm25s = a_hourly.get("pm2_5") or []
        aqis = a_hourly.get("us_aqi") or []
        aqi_by_ts: dict[datetime, tuple[float, int]] = {}
        last_pm25 = 18.0
        last_aqi = 65
        for idx, ts_str in enumerate(a_times):
            dt_utc = _parse_iso_utc(ts_str)
            raw_pm25 = pm25s[idx] if idx < len(pm25s) else None
            raw_aqi = aqis[idx] if idx < len(aqis) else None
            if raw_pm25 is None and raw_aqi is None:
                null_aqi_hours += 1
            last_pm25 = _safe_float(raw_pm25, last_pm25)
            last_aqi = _safe_int(raw_aqi, last_aqi)
            aqi_by_ts[dt_utc] = (last_pm25, last_aqi)

        last_temp = 28.0
        last_app = 29.0
        last_hum = 60.0
        last_wind = 10.0
        for idx, ts_str in enumerate(w_times):
            dt_utc = _parse_iso_utc(ts_str)
            if dt_utc < start_hour_utc or dt_utc > end_hour_utc:
                continue

            raw_temp = temps[idx] if idx < len(temps) else None
            if raw_temp is None:
                null_weather_hours += 1
            temp_c = _safe_float(raw_temp, last_temp)
            last_temp = temp_c
            apparent_temp_c = _safe_float(app_temps[idx] if idx < len(app_temps) else None, temp_c if raw_temp is not None else last_app)
            last_app = apparent_temp_c
            precip_mm = max(0.0, _safe_float(precips[idx] if idx < len(precips) else None, 0.0))
            humidity_pct = min(100.0, max(5.0, _safe_float(hums[idx] if idx < len(hums) else None, last_hum)))
            last_hum = humidity_pct
            wind_kmh = max(0.0, _safe_float(winds[idx] if idx < len(winds) else None, last_wind))
            last_wind = wind_kmh
            pm25_ugm3, us_aqi = aqi_by_ts.get(dt_utc, (last_pm25, last_aqi))

            series_map[(pin_code, dt_utc)] = {
                "temp_c": round(temp_c, 2),
                "apparent_temp_c": round(apparent_temp_c, 2),
                "precip_mm": round(precip_mm, 2),
                "humidity_pct": round(humidity_pct, 2),
                "wind_kmh": round(wind_kmh, 2),
                "pm25_ugm3": round(max(0.0, pm25_ugm3), 2),
                "us_aqi": max(0, int(us_aqi)),
            }

    stats = {
        "http_calls": 2,
        "locations": len(pincodes),
        "parsed_pin_hours": len(series_map),
        "fallback_weather_hours": null_weather_hours,
        "fallback_aqi_hours": null_aqi_hours,
    }
    return series_map, stats


def _index_events(raw_events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    parsed: list[dict[str, Any]] = []
    for ev in raw_events:
        parsed.append(
            {
                "city_id": str(ev["city_id"]),
                "pin_code": str(ev["pin_code"]) if ev.get("pin_code") else None,
                "is_city_wide": bool(ev.get("is_city_wide", ev.get("pin_code") is None)),
                "event_category": str(ev.get("event_category", "NONE")),
                "intensity_score": float(ev.get("intensity_score", 0.0)),
                "starts_at_utc": _parse_iso_utc(str(ev["starts_at_utc"])),
                "ends_at_utc": _parse_iso_utc(str(ev["ends_at_utc"])),
            }
        )
    return parsed


def _match_event(
    city_id: str,
    pin_code: str,
    hour_utc: datetime,
    events: list[dict[str, Any]],
) -> tuple[float, str]:
    best_intensity = 0.0
    best_category = "NONE"
    for ev in events:
        if ev["city_id"] != city_id:
            continue
        if not (ev["starts_at_utc"] <= hour_utc <= ev["ends_at_utc"]):
            continue
        if not (ev["is_city_wide"] or ev["pin_code"] == pin_code):
            continue
        if ev["intensity_score"] > best_intensity:
            best_intensity = ev["intensity_score"]
            best_category = ev["event_category"]
    return best_intensity, best_category


def _deterministic_rng(seed: int, pin_code: str, hour_utc: datetime) -> random.Random:
    digest = hashlib.blake2b(
        f"{seed}:{pin_code}:{hour_utc.isoformat()}".encode("utf-8"),
        digest_size=8,
    ).digest()
    return random.Random(int.from_bytes(digest, "big"))


def build_backfill_silver_rows(
    pincodes: list[dict[str, Any]],
    events: list[dict[str, Any]],
    weather_series: dict[tuple[str, datetime], dict[str, Any]],
    silver_start_utc: datetime,
    end_hour_utc: datetime,
    now_utc: datetime,
    *,
    seed: int = 202609,
    treatment_trigger_score: float = 55.0,
) -> tuple[list[tuple[Any, ...]], dict[str, int]]:
    """Build deterministic causal Silver rows (`pin_code x hour_utc`) from real weather + events."""
    parsed_events = _index_events(events)
    rows: list[tuple[Any, ...]] = []
    treatment_boost_hours = 0
    missing_weather_fallbacks = 0

    hours: list[datetime] = []
    cur = silver_start_utc
    while cur <= end_hour_utc:
        hours.append(cur)
        cur += timedelta(hours=1)

    for pin in pincodes:
        pin_code = str(pin["pin_code"])
        city_id = str(pin["city_id"])
        cohort = str(pin["cohort"])
        baseline_orders = float(pin["baseline_hourly_orders"])
        base_aov = float(pin["avg_order_value_inr"])

        for hour_utc in hours:
            w = weather_series.get((pin_code, hour_utc))
            if w is None:
                missing_weather_fallbacks += 1
                w = {
                    "temp_c": 28.0,
                    "apparent_temp_c": 29.0,
                    "precip_mm": 0.0,
                    "humidity_pct": 60.0,
                    "wind_kmh": 10.0,
                    "pm25_ugm3": 18.0,
                    "us_aqi": 65,
                }

            event_intensity, event_category = _match_event(city_id, pin_code, hour_utc, parsed_events)

            # Evaluate organic exogenous demand lift first to determine historical TREATMENT ad boost
            organic_factors = compute_demand_factors(
                baseline_hourly_orders=baseline_orders,
                ts_utc=hour_utc,
                precip_mm=w["precip_mm"],
                apparent_temp_c=w["apparent_temp_c"],
                us_aqi=float(w["us_aqi"]),
                event_intensity=event_intensity,
                active_ad_multiplier=1.0,
            )
            _, spike_score = compute_spike_score(
                predicted_orders=organic_factors.organic_expected_orders,
                counterfactual_baseline_orders=organic_factors.baseline_orders,
            )

            # Guardrail #8: CONTROL cohort never receives automated boost multipliers
            if cohort == "TREATMENT" and spike_score >= treatment_trigger_score:
                active_mult = min(2.25, max(1.35, compute_recommended_multiplier(spike_score)))
                treatment_boost_hours += 1
            else:
                active_mult = 1.0

            boosted_factors = (
                organic_factors
                if active_mult == 1.0
                else compute_demand_factors(
                    baseline_hourly_orders=baseline_orders,
                    ts_utc=hour_utc,
                    precip_mm=w["precip_mm"],
                    apparent_temp_c=w["apparent_temp_c"],
                    us_aqi=float(w["us_aqi"]),
                    event_intensity=event_intensity,
                    active_ad_multiplier=active_mult,
                )
            )

            rng = _deterministic_rng(seed, pin_code, hour_utc)
            order_count = sample_hourly_orders(boosted_factors.expected_orders, rng=rng)
            aov_inr = round(base_aov * (1.0 + rng.uniform(-0.04, 0.04)), 2)
            gmv_inr = round(order_count * aov_inr, 2)

            rows.append(
                (
                    pin_code,
                    city_id,
                    cohort,
                    hour_utc,
                    float(w["temp_c"]),
                    float(w["apparent_temp_c"]),
                    float(w["precip_mm"]),
                    float(w["humidity_pct"]),
                    float(w["wind_kmh"]),
                    float(w["pm25_ugm3"]),
                    int(w["us_aqi"]),
                    float(event_intensity),
                    event_category,
                    int(order_count),
                    float(gmv_inr),
                    float(aov_inr),
                    float(active_mult),
                    now_utc,
                )
            )

    summary = {
        "silver_rows": len(rows),
        "hours_per_pin": len(hours),
        "treatment_boost_pin_hours": treatment_boost_hours,
        "missing_weather_fallbacks": missing_weather_fallbacks,
    }
    return rows, summary


def write_silver_backfill_to_iceberg(
    spark: Any,
    silver_rows: list[tuple[Any, ...]],
    silver_start_utc: datetime,
    end_hour_utc: datetime,
    *,
    batch_rows: int = 10800,
) -> int:
    """Materialize Silver backfill rows in bounded chunks and `MERGE INTO` Iceberg."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType, TimestampType

    silver_schema = StructType(
        [
            StructField("pin_code", StringType(), False),
            StructField("city_id", StringType(), False),
            StructField("cohort", StringType(), False),
            StructField("hour_utc", TimestampType(), False),
            StructField("temp_c", DoubleType(), False),
            StructField("apparent_temp_c", DoubleType(), False),
            StructField("precip_mm", DoubleType(), False),
            StructField("humidity_pct", DoubleType(), False),
            StructField("wind_kmh", DoubleType(), False),
            StructField("pm25_ugm3", DoubleType(), False),
            StructField("us_aqi", IntegerType(), False),
            StructField("event_intensity", DoubleType(), False),
            StructField("primary_event_category", StringType(), False),
            StructField("order_count", IntegerType(), False),
            StructField("gmv_inr", DoubleType(), False),
            StructField("avg_order_value_inr", DoubleType(), False),
            StructField("avg_active_multiplier", DoubleType(), False),
            StructField("updated_at_utc", TimestampType(), False),
        ]
    )

    total_merged = 0
    for offset in range(0, len(silver_rows), max(1, batch_rows)):
        chunk = silver_rows[offset : offset + max(1, batch_rows)]
        silver_df = (
            spark.createDataFrame(chunk, schema=silver_schema)
            .repartition(4, F.to_date("hour_utc"))
            .sortWithinPartitions("hour_utc", "pin_code")
        )
        materialized = silver_df.localCheckpoint(eager=True)
        materialized.createOrReplaceTempView("tmp_backfill_silver_stage")
        staged_count = materialized.count()

        spark.sql(
            f"""
            MERGE INTO {SILVER_TABLE} AS target
            USING tmp_backfill_silver_stage AS source
            ON target.pin_code = source.pin_code AND target.hour_utc = source.hour_utc
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )
        total_merged += staged_count

    logger.info(
        "Merged %d backfill rows into %s for [%s, %s]",
        total_merged,
        SILVER_TABLE,
        silver_start_utc.isoformat(),
        end_hour_utc.isoformat(),
    )
    return total_merged


def run_backfill(
    spark: Any,
    *,
    days: int = 90,
    end_hour_utc: datetime | None = None,
    seed: int = 202609,
    chunk_days: int = 10,
    sync_clickhouse: bool = False,
) -> dict[str, Any]:
    """Execute full 90-day Open-Meteo archive fetch + causal POS Silver & Gold Iceberg backfill."""
    if days < 1:
        raise ValueError("days must be >= 1")
    if chunk_days < 1:
        raise ValueError("chunk_days must be >= 1")

    end_dt = (end_hour_utc or datetime.now(timezone.utc)).astimezone(timezone.utc).replace(
        minute=0, second=0, microsecond=0
    )
    gold_start_dt = end_dt - timedelta(hours=days * 24 - 1)
    silver_start_dt = gold_start_dt - timedelta(hours=LAG_HISTORY_HOURS)
    now_utc = datetime.now(timezone.utc)

    pincodes = load_pincodes_raw()
    events = load_events_calendar_raw()

    weather_series, fetch_stats = fetch_batched_historical_weather_and_aqi(
        pincodes=pincodes,
        start_hour_utc=silver_start_dt,
        end_hour_utc=end_dt,
    )
    logger.info("Fetched Open-Meteo archive weather + AQI: %s", fetch_stats)

    silver_rows, build_stats = build_backfill_silver_rows(
        pincodes=pincodes,
        events=events,
        weather_series=weather_series,
        silver_start_utc=silver_start_dt,
        end_hour_utc=end_dt,
        now_utc=now_utc,
        seed=seed,
    )
    # Sort chronologically so each bounded Silver batch covers compact daily partitions
    silver_rows.sort(key=lambda r: (r[3], r[0]))
    logger.info("Generated causal Silver backfill rows: %s", build_stats)

    silver_merged = write_silver_backfill_to_iceberg(
        spark=spark,
        silver_rows=silver_rows,
        silver_start_utc=silver_start_dt,
        end_hour_utc=end_dt,
        batch_rows=chunk_days * 24 * len(pincodes),
    )

    # Chunk Gold MERGE INTO in bounded windows so Iceberg fanout Parquet writers stay well within Spark JVM heap
    gold_merged = 0
    chunk_start = gold_start_dt
    chunk_hours = chunk_days * 24
    while chunk_start <= end_dt:
        chunk_end = min(end_dt, chunk_start + timedelta(hours=chunk_hours - 1))
        gold_merged += merge_silver_to_gold(
            spark=spark,
            start_hour_utc=chunk_start,
            end_hour_utc=chunk_end,
            now_utc=now_utc,
        )
        chunk_start = chunk_end + timedelta(hours=1)

    ch_synced = (
        sync_silver_actuals_to_clickhouse(spark, gold_start_dt, end_dt, now_utc)
        if sync_clickhouse
        else 0
    )

    return {
        "days": days,
        "chunk_days": chunk_days,
        "silver_start_hour_utc": silver_start_dt.isoformat(),
        "gold_start_hour_utc": gold_start_dt.isoformat(),
        "end_hour_utc": end_dt.isoformat(),
        "fetch_stats": fetch_stats,
        "build_stats": build_stats,
        "silver_merged_rows": silver_merged,
        "gold_merged_rows": gold_merged,
        "clickhouse_actuals_synced_rows": ch_synced,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="GeoSurge 90-Day Open-Meteo Archive & Causal Backfill")
    parser.add_argument(
        "--days",
        type=int,
        default=90,
        help="Target Gold lookback days (writes days + 7d lag warmup into Silver).",
    )
    parser.add_argument(
        "--end-hour-utc",
        default=None,
        help="Optional ISO-8601 UTC end hour override (defaults to current truncated UTC hour).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=202609,
        help="Deterministic PRNG seed for causal POS order sampling.",
    )
    parser.add_argument(
        "--sync-clickhouse",
        action="store_true",
        help="Also sync backfilled hourly actuals into ClickHouse geosurge_olap.hourly_actuals.",
    )
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    end_dt = _parse_utc_hour(args.end_hour_utc) if args.end_hour_utc else None

    spark = build_spark_session("GeoSurge-90d-Archive-Backfill")
    try:
        init_iceberg_tables(spark)
        summary = run_backfill(
            spark=spark,
            days=args.days,
            end_hour_utc=end_dt,
            seed=args.seed,
            sync_clickhouse=args.sync_clickhouse,
        )
        logger.info("Backfill complete: %s", summary)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
