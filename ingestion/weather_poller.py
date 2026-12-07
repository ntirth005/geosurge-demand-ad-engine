"""Batched Open-Meteo Weather & Air Quality Poller (`weather.raw.hourly`).

Enforces Guardrail #4: fetches ALL 30 Indian metro pin codes in 1 Weather HTTP request
and 1 Air Quality HTTP request per 15-minute poll cycle (192 HTTP calls/day total).
Emits both current observations (`is_forecast=False`) and 48h forecast slots
(`is_forecast=True`, tagged with `forecast_issued_at_utc`).
"""

from __future__ import annotations

import argparse
import logging
import os
from datetime import UTC, datetime
from typing import Any

from ingestion.base_connector import write_health_heartbeat
from ingestion.kafka_utils import (
    GracefulShutdown,
    KafkaEventPublisher,
    fetch_json_with_retries,
)
from shared import load_pincodes_raw
from shared.live_signal_collectors import extract_weather_momentum_from_open_meteo
from shared.schemas import WeatherEvent

logger = logging.getLogger("geosurge.weather_poller")

WEATHER_TOPIC = "weather.raw.hourly"
WEATHER_MOMENTUM_TOPIC = "signals.weather.momentum"
OPEN_METEO_WEATHER_URL = "https://api.open-meteo.com/v1/forecast"
OPEN_METEO_AQI_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"


def build_open_meteo_params(pincodes: list[dict[str, Any]]) -> tuple[dict[str, Any], dict[str, Any]]:
    """Build single batched query param dicts covering all 30 coordinates (curr + 48h + past 7d)."""
    lats = ",".join(f"{pin['lat']:.4f}" for pin in pincodes)
    lons = ",".join(f"{pin['lon']:.4f}" for pin in pincodes)

    weather_params = {
        "latitude": lats,
        "longitude": lons,
        "current": "temperature_2m,apparent_temperature,precipitation,rain,relative_humidity_2m,wind_speed_10m,weather_code",
        "hourly": "temperature_2m,apparent_temperature,precipitation,relative_humidity_2m,wind_speed_10m",
        "past_days": 7,
        "forecast_days": 2,
        "timezone": "UTC",
    }
    aqi_params = {
        "latitude": lats,
        "longitude": lons,
        "current": "pm2_5,us_aqi,european_aqi",
        "hourly": "pm2_5,us_aqi",
        "forecast_days": 2,
        "timezone": "UTC",
    }
    return weather_params, aqi_params


def _parse_iso_utc(ts_text: str) -> datetime:
    cleaned = ts_text.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    dt = datetime.fromisoformat(cleaned)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _safe_float(value: Any, default: float = 0.0) -> float:
    return default if value is None else float(value)


def _safe_int(value: Any, default: int = 0) -> int:
    return default if value is None else int(round(float(value)))


def parse_batched_open_meteo_responses(
    pincodes: list[dict[str, Any]],
    weather_response: Any,
    aqi_response: Any,
    issued_at_utc: datetime | None = None,
) -> tuple[list[dict[str, Any]], list[tuple[str, dict[str, Any]]]]:
    """Transform batched Open-Meteo Weather + AQI JSON arrays into WeatherEvent dicts + errors."""
    now_utc = issued_at_utc or datetime.now(UTC)
    weather_items = weather_response if isinstance(weather_response, list) else [weather_response]
    aqi_items = aqi_response if isinstance(aqi_response, list) else [aqi_response]

    if len(weather_items) != len(pincodes) or len(aqi_items) != len(pincodes):
        raise ValueError(
            f"Expected {len(pincodes)} batched location items, got weather={len(weather_items)}, aqi={len(aqi_items)}"
        )

    records: list[dict[str, Any]] = []
    errors: list[tuple[str, dict[str, Any]]] = []

    for pin, w_obj, a_obj in zip(pincodes, weather_items, aqi_items, strict=True):
        pin_code = pin["pin_code"]
        city_id = pin["city_id"]

        # 1. Current observation snapshot (is_forecast=False)
        try:
            w_cur = w_obj["current"]
            a_cur = a_obj.get("current") or {}
            records.append(
                {
                    "event_ts_utc": _parse_iso_utc(w_cur["time"]),
                    "ingested_at_utc": now_utc,
                    "pin_code": pin_code,
                    "city_id": city_id,
                    "temp_c": _safe_float(w_cur.get("temperature_2m")),
                    "apparent_temp_c": _safe_float(w_cur.get("apparent_temperature"), _safe_float(w_cur.get("temperature_2m"))),
                    "precip_mm": _safe_float(w_cur.get("precipitation")),
                    "rain_mm": _safe_float(w_cur.get("rain"), _safe_float(w_cur.get("precipitation"))),
                    "humidity_pct": _safe_float(w_cur.get("relative_humidity_2m"), 50.0),
                    "wind_kmh": _safe_float(w_cur.get("wind_speed_10m")),
                    "weather_code": _safe_int(w_cur.get("weather_code")),
                    "pm25_ugm3": _safe_float(a_cur.get("pm2_5"), 20.0),
                    "us_aqi": _safe_int(a_cur.get("us_aqi"), 65),
                    "is_forecast": False,
                    "forecast_issued_at_utc": None,
                    "source": "open-meteo",
                }
            )
        except Exception as exc:
            errors.append((f"Current weather parse failed for {pin_code}: {exc}", {"weather": w_obj, "aqi": a_obj}))

        # 2. 48-hour forecast fan-out (is_forecast=True); skip past_days history slots for weather.raw.hourly
        w_hourly = w_obj.get("hourly") or {}
        a_hourly = a_obj.get("hourly") or {}
        w_times: list[str] = w_hourly.get("time") or []
        a_times: list[str] = a_hourly.get("time") or []
        a_index = {t: idx for idx, t in enumerate(a_times)}

        # Only emit last 48 slots when past_days=7 is included so weather.raw.hourly stays compact
        start_idx = max(0, len(w_times) - 48) if len(w_times) > 48 else 0

        for idx in range(start_idx, len(w_times)):
            ts_str = w_times[idx]
            try:
                a_idx = a_index.get(ts_str)
                pm25 = (
                    _safe_float(a_hourly.get("pm2_5", [None])[a_idx], 20.0)
                    if a_idx is not None and a_idx < len(a_hourly.get("pm2_5", []))
                    else 20.0
                )
                us_aqi = (
                    _safe_int(a_hourly.get("us_aqi", [None])[a_idx], 65)
                    if a_idx is not None and a_idx < len(a_hourly.get("us_aqi", []))
                    else 65
                )
                precip = _safe_float(w_hourly.get("precipitation", [0.0])[idx])
                temp = _safe_float(w_hourly.get("temperature_2m", [25.0])[idx])
                records.append(
                    {
                        "event_ts_utc": _parse_iso_utc(ts_str),
                        "ingested_at_utc": now_utc,
                        "pin_code": pin_code,
                        "city_id": city_id,
                        "temp_c": temp,
                        "apparent_temp_c": _safe_float(w_hourly.get("apparent_temperature", [temp])[idx], temp),
                        "precip_mm": precip,
                        "rain_mm": precip,
                        "humidity_pct": _safe_float(w_hourly.get("relative_humidity_2m", [50.0])[idx], 50.0),
                        "wind_kmh": _safe_float(w_hourly.get("wind_speed_10m", [0.0])[idx]),
                        "weather_code": 63 if precip >= 7.5 else (51 if precip > 0.0 else 0),
                        "pm25_ugm3": pm25,
                        "us_aqi": us_aqi,
                        "is_forecast": True,
                        "forecast_issued_at_utc": now_utc,
                        "source": "open-meteo",
                    }
                )
            except Exception as exc:
                errors.append((f"Forecast parse failed for {pin_code}@{ts_str}: {exc}", {"pin_code": pin_code, "time": ts_str}))

    return records, errors


def poll_once(publisher: KafkaEventPublisher, pincodes: list[dict[str, Any]]) -> dict[str, int]:
    """Execute one batched poll cycle emitting both `weather.raw.hourly` and `signals.weather.momentum`."""
    import httpx

    weather_params, aqi_params = build_open_meteo_params(pincodes)
    timeout = httpx.Timeout(connect=5.0, read=10.0, write=5.0, pool=5.0)
    http_calls = 0
    published = 0
    momentum_published = 0
    dlq_count = 0

    with httpx.Client(timeout=timeout) as client:
        try:
            weather_resp = fetch_json_with_retries(client, OPEN_METEO_WEATHER_URL, params=weather_params)
            http_calls += 1
            aqi_resp = fetch_json_with_retries(client, OPEN_METEO_AQI_URL, params=aqi_params)
            http_calls += 1
        except Exception as exc:
            logger.error("Open-Meteo batched fetch failed: %s", exc)
            publisher.publish_dlq(
                source_topic=WEATHER_TOPIC,
                producer_service="geosurge-connector-weather",
                error=exc,
                raw_payload={"weather_url": OPEN_METEO_WEATHER_URL, "aqi_url": OPEN_METEO_AQI_URL},
            )
            publisher.flush()
            write_health_heartbeat("geosurge-connector-weather", status="degraded")
            return {"http_calls": http_calls, "published": 0, "momentum_published": 0, "dlq": 1}

    now_utc = datetime.now(UTC)
    try:
        raw_records, parse_errors = parse_batched_open_meteo_responses(
            pincodes, weather_resp, aqi_resp, issued_at_utc=now_utc
        )
    except Exception as exc:
        publisher.publish_dlq(WEATHER_TOPIC, "geosurge-connector-weather", exc, {"error": "batched_length_mismatch"})
        publisher.flush()
        write_health_heartbeat("geosurge-connector-weather", status="degraded")
        return {"http_calls": http_calls, "published": 0, "momentum_published": 0, "dlq": 1}

    for err_msg, raw_obj in parse_errors:
        publisher.publish_dlq(WEATHER_TOPIC, "geosurge-connector-weather", err_msg, raw_obj)
        dlq_count += 1

    for raw in raw_records:
        try:
            event = WeatherEvent.model_validate(raw)
            publisher.publish_model(WEATHER_TOPIC, key=event.pin_code, model=event)
            published += 1
        except Exception as exc:
            publisher.publish_dlq(WEATHER_TOPIC, "geosurge-connector-weather", exc, raw)
            dlq_count += 1

    # Also emit versioned v1.0 SignalEnvelopes to `signals.weather.momentum` from the same batched fetch
    try:
        momentum_envelopes = extract_weather_momentum_from_open_meteo(
            pincodes, weather_resp, aqi_resp, now_utc=now_utc
        )
        for env in momentum_envelopes:
            publisher.publish_json(WEATHER_MOMENTUM_TOPIC, key=env.pin_code, payload=env.to_dict())
            momentum_published += 1
    except Exception as exc:
        publisher.publish_dlq(WEATHER_MOMENTUM_TOPIC, "geosurge-connector-weather", exc, {"error": "momentum_extract"})
        dlq_count += 1

    publisher.flush()
    write_health_heartbeat("geosurge-connector-weather", status="healthy", published_total=published + momentum_published)
    logger.info(
        "Weather poll complete: http_calls=%d (30 pins), weather_raw=%d, momentum=%d, dlq=%d",
        http_calls,
        published,
        momentum_published,
        dlq_count,
    )
    return {
        "http_calls": http_calls,
        "published": published,
        "momentum_published": momentum_published,
        "dlq": dlq_count,
    }


def run_forever(shutdown: GracefulShutdown | None = None, once: bool = False) -> None:
    coord = shutdown or GracefulShutdown()
    coord.register()
    interval_sec = int(os.getenv("WEATHER_POLL_INTERVAL_SEC", "900"))
    pincodes = load_pincodes_raw()
    publisher = KafkaEventPublisher(client_id="geosurge-connector-weather")
    write_health_heartbeat("geosurge-connector-weather", status="starting")

    try:
        while not coord.is_stopping:
            poll_once(publisher, pincodes)
            if once:
                break
            coord.sleep(interval_sec)
    finally:
        publisher.flush(timeout=10.0)
        logger.info("Weather connector flushed and stopped cleanly.")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser(description="GeoSurge Isolated Weather & 6h/7d Momentum Connector")
    parser.add_argument("--once", action="store_true", help="Run a single batched poll cycle and exit")
    args = parser.parse_args()
    run_forever(once=args.once)


if __name__ == "__main__":
    main()
