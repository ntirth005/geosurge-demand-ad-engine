"""Multi-factor product assortment service fusing live APIs, ingested telemetry & synthetic feeds."""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from typing import Any

from engine.config import EngineSettings
from ingestion.nearby_events_poller import fetch_nearby_city_context
from ingestion.sports_schedule_poller import fetch_sports_schedules
from ingestion.traffic_poller import fetch_traffic_for_pin
from shared import load_pincodes_by_code, load_pincodes_raw
from shared.product_assortment import (
    DATA_SOURCE_AVAILABILITY,
    compute_sports_signal_for_pin,
    estimate_synthetic_road_traffic,
    generate_synthetic_wms_inventory,
    get_curated_sports_matches,
    get_nearby_pois_and_events,
    score_product_ranges_for_pin,
)
from shared.strategic_planner import build_strategic_plan_for_pin

logger = logging.getLogger("geosurge.engine.assortment")

# In-memory live telemetry overrides (TTL-bound, keyed by 6-digit pin_code)
_LIVE_WMS_OVERRIDES: dict[str, tuple[datetime, dict[str, dict[str, Any]]]] = {}
_LIVE_CLICKSTREAM_OVERRIDES: dict[str, tuple[datetime, dict[str, Any]]] = {}

# Short-lived external API response cache to preserve free-tier quotas
_EXTERNAL_CACHE: dict[str, tuple[datetime, Any]] = {}
_CACHE_TTL_SECONDS = 600


def record_live_wms_override(
    pin_code: str,
    items: list[dict[str, Any]],
    *,
    source: str = "ingested_live:wms_webhook",
    now_utc: datetime | None = None,
) -> int:
    """Store live WMS SKU stock levels for a pin code (expires after supply TTL)."""
    ref = (now_utc or datetime.now(UTC)).astimezone(UTC)
    existing = _LIVE_WMS_OVERRIDES.get(pin_code)
    merged: dict[str, dict[str, Any]] = dict(existing[1]) if existing else {}
    for item in items:
        sku_id = str(item["sku_id"])
        merged[sku_id] = {
            "on_hand_qty": int(item["on_hand_qty"]),
            "reserved_qty": int(item.get("reserved_qty", 0)),
            "hours_to_expiry": item.get("hours_to_expiry"),
            "data_source": source,
        }
    _LIVE_WMS_OVERRIDES[pin_code] = (ref, merged)
    return len(items)


def record_live_clickstream_override(
    pin_code: str,
    payload: dict[str, Any],
    *,
    now_utc: datetime | None = None,
) -> None:
    """Store live mobile/web app search & clickstream window for a pin code."""
    ref = (now_utc or datetime.now(UTC)).astimezone(UTC)
    _LIVE_CLICKSTREAM_OVERRIDES[pin_code] = (ref, {**payload, "event_ts_utc": ref.isoformat()})


def clear_assortment_caches() -> None:
    """Reset in-memory overrides and external API cache (used in tests)."""
    _LIVE_WMS_OVERRIDES.clear()
    _LIVE_CLICKSTREAM_OVERRIDES.clear()
    _EXTERNAL_CACHE.clear()


def _get_fresh_wms_override(pin_code: str, now_utc: datetime, ttl_minutes: int) -> dict[str, dict[str, Any]] | None:
    entry = _LIVE_WMS_OVERRIDES.get(pin_code)
    if entry is None:
        return None
    ts, data = entry
    if now_utc - ts > timedelta(minutes=ttl_minutes):
        return None
    return data


def _get_fresh_clickstream_override(pin_code: str, now_utc: datetime, ttl_minutes: int) -> dict[str, Any] | None:
    entry = _LIVE_CLICKSTREAM_OVERRIDES.get(pin_code)
    if entry is None:
        return None
    ts, data = entry
    if now_utc - ts > timedelta(minutes=ttl_minutes):
        return None
    return data


def _get_cached_sports_matches(settings: EngineSettings, now_utc: datetime) -> list[dict[str, Any]]:
    cached = _EXTERNAL_CACHE.get("sports_matches")
    if cached and (now_utc - cached[0]).total_seconds() < _CACHE_TTL_SECONDS:
        return cached[1]

    has_live_key = bool(
        settings.cricketdata_api_key or settings.thesportsdb_api_key or settings.football_data_api_key
    )
    if has_live_key and settings.app_env != "test":
        fixtures = fetch_sports_schedules(
            now_utc=now_utc,
            cricketdata_api_key=settings.cricketdata_api_key,
            thesportsdb_api_key=settings.thesportsdb_api_key,
            football_data_api_key=settings.football_data_api_key,
            allow_live_network=True,
        )
    else:
        fixtures = get_curated_sports_matches("ALL", now_utc=now_utc)

    _EXTERNAL_CACHE["sports_matches"] = (now_utc, fixtures)
    return fixtures


def _get_cached_nearby_context(
    settings: EngineSettings, now_utc: datetime
) -> tuple[dict[str, list[dict[str, Any]]], list[dict[str, Any]]]:
    cached = _EXTERNAL_CACHE.get("nearby_context")
    if cached and (now_utc - cached[0]).total_seconds() < _CACHE_TTL_SECONDS:
        return cached[1]

    if settings.app_env != "test" and (settings.ticketmaster_api_key or settings.enable_osm_overpass_live):
        ctx = fetch_nearby_city_context(
            now_utc=now_utc,
            ticketmaster_api_key=settings.ticketmaster_api_key,
            enable_osm_overpass=settings.enable_osm_overpass_live,
            allow_live_network=True,
        )
    else:
        ctx = ({"BLR": [], "BOM": [], "DEL": []}, [])

    _EXTERNAL_CACHE["nearby_context"] = (now_utc, ctx)
    return ctx


def _resolve_traffic_for_pin(
    pin_meta: dict[str, Any],
    settings: EngineSettings,
    now_utc: datetime,
    precip_mm: float,
) -> dict[str, Any]:
    pin_code = str(pin_meta["pin_code"])
    city_id = str(pin_meta["city_id"])
    cache_key = f"traffic:{pin_code}"
    cached = _EXTERNAL_CACHE.get(cache_key)
    if cached and (now_utc - cached[0]).total_seconds() < _CACHE_TTL_SECONDS:
        return cached[1]

    if settings.app_env != "test" and (settings.tomtom_api_key or settings.here_api_key):
        try:
            import httpx

            with httpx.Client(timeout=httpx.Timeout(connect=3.0, read=6.0, write=3.0, pool=3.0)) as client:
                result = fetch_traffic_for_pin(
                    pin_meta,
                    now_utc=now_utc,
                    precip_mm=precip_mm,
                    tomtom_api_key=settings.tomtom_api_key,
                    here_api_key=settings.here_api_key,
                    client=client,
                )
        except Exception as exc:
            logger.warning("Traffic live lookup fallback for %s: %s", pin_code, exc)
            result = estimate_synthetic_road_traffic(pin_code, city_id, now_utc, precip_mm=precip_mm)
    else:
        result = estimate_synthetic_road_traffic(pin_code, city_id, now_utc, precip_mm=precip_mm)

    _EXTERNAL_CACHE[cache_key] = (now_utc, result)
    return result


def evaluate_pin_assortment(
    *,
    pin_code: str,
    settings: EngineSettings,
    score_row: dict[str, Any] | None = None,
    now_utc: datetime | None = None,
    include_full_wms: bool = False,
) -> dict[str, Any]:
    """Compute multi-factor product range recommendations for a single pin code."""
    ref = (now_utc or datetime.now(UTC)).astimezone(UTC)
    pins_by_code = load_pincodes_by_code()
    pin_meta = pins_by_code.get(pin_code)
    if pin_meta is None:
        raise KeyError(f"Pin code {pin_code} is not registered.")

    city_id = str(pin_meta["city_id"])
    row = score_row or {}
    precip_mm = float(row.get("precip_mm", 0.0))
    temp_c = float(row.get("temp_c", 28.0))
    us_aqi = float(row.get("us_aqi", 75.0))

    fixtures = _get_cached_sports_matches(settings, ref)
    sports_sig = compute_sports_signal_for_pin(pin_code, city_id, fixtures, ref)
    traffic_sig = _resolve_traffic_for_pin(pin_meta, settings, ref, precip_mm)

    ttl = settings.supply_telemetry_ttl_minutes
    wms_overrides = _get_fresh_wms_override(pin_code, ref, ttl)
    wms_rows = generate_synthetic_wms_inventory(pin_code, city_id, ref, overrides=wms_overrides)
    clickstream_override = _get_fresh_clickstream_override(pin_code, ref, ttl)

    city_pois, holidays = _get_cached_nearby_context(settings, ref)
    nearby_sig = get_nearby_pois_and_events(
        pin_code=pin_code,
        city_id=city_id,
        now_utc=ref,
        live_pois=city_pois.get(city_id) or None,
        live_holidays=holidays,
    )

    result = score_product_ranges_for_pin(
        pin_code=pin_code,
        city_id=city_id,
        now_utc=ref,
        precip_mm=precip_mm,
        apparent_temp_c=temp_c,
        us_aqi=us_aqi,
        sports_signal=sports_sig,
        traffic_signal=traffic_sig,
        wms_inventory=wms_rows,
        clickstream_signal=clickstream_override,
        nearby_signal=nearby_sig,
    )
    result["zone_name"] = pin_meta["zone_name"]
    result["cohort"] = pin_meta["cohort"]
    result["demand_spike_score"] = round(float(row.get("spike_score", 0.0)), 2)
    result["signals"]["weather_aqi"]["data_source"] = "live:docker_open_meteo" if score_row else "fallback:city_profile"
    plan_input = dict(result)
    plan_input["wms_inventory_skus"] = wms_rows
    plan = build_strategic_plan_for_pin(pin_eval=plan_input, now_utc=ref)
    brief = plan["ad_brief"]
    result["strategic_verdict"] = brief["verdict"]
    result["strategic_primary_category"] = brief["primary_category"]
    result["real_signal_score"] = brief["real_signal_score"]
    result["expected_demand_lift_pct"] = brief["expected_demand_lift_pct"]
    result["recommended_budget_multiplier"] = brief["recommended_budget_multiplier"]
    result["budget_shift_pct"] = brief["budget_shift_pct"]
    result["stock_buffer_pct"] = brief["stock_buffer_pct"]
    result["primary_offer_title"] = brief["bundle_offer"]["title"]
    result["daily_budget_inr"] = brief["daily_budget_inr"]
    result["expected_net_profit_inr"] = brief["expected_net_profit_inr"]
    if include_full_wms:
        result["wms_inventory_skus"] = wms_rows
        result["strategic_plan"] = plan
    return result


def evaluate_city_assortment(
    *,
    city_id: str,
    settings: EngineSettings,
    scores_by_pin: dict[str, dict[str, Any]],
    now_utc: datetime | None = None,
) -> list[dict[str, Any]]:
    """Compute ranked product range recommendations across all pins in a city (or ALL)."""
    ref = (now_utc or datetime.now(UTC)).astimezone(UTC)
    target_city = city_id.upper() if city_id and city_id.upper() != "ALL" else None
    pins = [
        p
        for p in load_pincodes_raw()
        if target_city is None or str(p["city_id"]).upper() == target_city
    ]
    items: list[dict[str, Any]] = []
    for pin in pins:
        pin_code = str(pin["pin_code"])
        items.append(
            evaluate_pin_assortment(
                pin_code=pin_code,
                settings=settings,
                score_row=scores_by_pin.get(pin_code),
                now_utc=ref,
                include_full_wms=False,
            )
        )
    items.sort(
        key=lambda item: (
            -(item["recommendations"][0]["composite_score"] if item["recommendations"] else 0.0),
            item["pin_code"],
        )
    )
    return items


def get_data_source_status(settings: EngineSettings) -> list[dict[str, Any]]:
    """Return external API vs synthetic availability matrix with live key configuration booleans."""
    key_map = {
        "CRICKETDATA_API_KEY": bool(settings.cricketdata_api_key.strip()),
        "THESPORTSDB_API_KEY": bool(settings.thesportsdb_api_key.strip()),
        "FOOTBALL_DATA_API_KEY": bool(settings.football_data_api_key.strip()),
        "TOMTOM_API_KEY": bool(settings.tomtom_api_key.strip()),
        "HERE_API_KEY": bool(settings.here_api_key.strip()),
        "TICKETMASTER_API_KEY": bool(settings.ticketmaster_api_key.strip()),
        "PREDICTHQ_API_TOKEN": bool(settings.predicthq_api_token.strip()),
        "SHOPIFY_WEBHOOK_SECRET": bool(settings.shopify_webhook_secret.strip()),
        "PETPOOJA_WEBHOOK_SECRET": bool(settings.petpooja_webhook_secret.strip()),
        "URBANPIPER_WEBHOOK_SECRET": bool(settings.urbanpiper_webhook_secret.strip()),
    }
    output: list[dict[str, Any]] = []
    for entry in DATA_SOURCE_AVAILABILITY:
        env_keys = list(entry.get("env_keys") or [])
        any_key_set = any(key_map.get(k, False) for k in env_keys)
        if entry["factor_id"] == "weather_aqi":
            active_mode = "LIVE_API"
        elif entry["factor_id"] == "wms_inventory":
            active_mode = "INGESTED_LIVE" if _LIVE_WMS_OVERRIDES else "SYNTHETIC_FEED"
        elif entry["factor_id"] == "app_clickstream":
            active_mode = "INGESTED_LIVE" if _LIVE_CLICKSTREAM_OVERRIDES else "SYNTHETIC_FEED"
        elif entry["factor_id"] == "pos_market_basket":
            active_mode = "SYNTHETIC_HISTORY_PLUS_POS_WEBHOOKS"
        elif any_key_set or (entry["factor_id"] == "nearby_events_pois" and settings.enable_osm_overpass_live):
            active_mode = "LIVE_API"
        else:
            active_mode = "SYNTHETIC_FALLBACK"

        output.append(
            {
                **entry,
                "active_mode": active_mode,
                "live_keys_configured": {k: key_map.get(k, False) for k in env_keys},
            }
        )
    return output


def fetch_clickhouse_live_signals(
    *,
    pin_code: str,
    city_id: str,
    settings: EngineSettings,
) -> list[dict[str, Any]]:
    """Query non-expired rows from `geosurge_olap.live_pillar_signals FINAL` in Docker mode."""
    if settings.analytics_backend != "clickhouse" or settings.app_env == "test":
        return []
    try:
        import clickhouse_connect

        client = clickhouse_connect.get_client(
            host=settings.clickhouse_host,
            port=settings.clickhouse_port,
            username=settings.clickhouse_user,
            password=settings.clickhouse_password,
            database=settings.clickhouse_db,
            connect_timeout=2,
            send_receive_timeout=4,
        )
        try:
            query = """
                SELECT
                    schema_version, event_id, event_ts_utc, ingested_at_utc, expires_at_utc,
                    half_life_minutes, connector_name, kafka_topic, signal_pillar, event_key,
                    city_id, pin_code, data_source, source_tag, severity_score, numeric_value,
                    numeric_unit, headline_summary, affected_sections_json, section_deltas_json,
                    confidence, raw_json
                FROM live_pillar_signals FINAL
                WHERE expires_at_utc > now()
                  AND pin_code IN (%(pin_code)s, 'CITY_WIDE', 'ALL_IN')
                  AND city_id IN (%(city_id)s, 'ALL', 'ALL_IN')
                ORDER BY ingested_at_utc DESC
                LIMIT 250
            """
            result = client.query(
                query,
                parameters={"pin_code": pin_code, "city_id": city_id.upper()},
            )
            columns = list(result.column_names)
            return [dict(zip(columns, row)) for row in result.result_rows]
        finally:
            client.close()
    except Exception as exc:
        logger.debug("ClickHouse live_pillar_signals unavailable for %s (%s); using live collectors", pin_code, exc)
        return []


def evaluate_pin_seven_pillar(
    *,
    pin_code: str,
    settings: EngineSettings,
    score_row: dict[str, Any] | None = None,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Evaluate 7-pillar (+ auto-discovered) signal waterfall backed by ClickHouse or live collectors."""
    from shared.seven_pillar_runtime import (
        envelopes_from_clickhouse_rows,
        evaluate_seven_pillar_for_pin,
    )

    ref = (now_utc or datetime.now(UTC)).astimezone(UTC)
    pins_by_code = load_pincodes_by_code()
    pin_meta = pins_by_code.get(pin_code)
    if pin_meta is None:
        raise KeyError(f"Pin code {pin_code} is not registered.")

    city_id = str(pin_meta["city_id"]).upper()
    ch_rows = fetch_clickhouse_live_signals(pin_code=pin_code, city_id=city_id, settings=settings)
    ch_envelopes = envelopes_from_clickhouse_rows(ch_rows) if ch_rows else None

    ttl = settings.supply_telemetry_ttl_minutes
    wms_overrides = _get_fresh_wms_override(pin_code, ref, ttl)
    wms_rows = generate_synthetic_wms_inventory(pin_code, city_id, ref, overrides=wms_overrides)

    return evaluate_seven_pillar_for_pin(
        pin_code=pin_code,
        now_utc=ref,
        wms_rows=wms_rows,
        score_row=score_row,
        clickhouse_envelopes=ch_envelopes,
        allow_live_network=settings.app_env != "test",
    )

