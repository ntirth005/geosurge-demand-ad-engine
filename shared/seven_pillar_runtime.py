"""Shared 7-pillar live signal runtime, preset real-time injector, and conclusion-diff engine.

Pure Python 3.11+ stdlib so both `scripts/preview_server.py` (local bridge) and
`engine/services/assortment_service.py` (Docker FastAPI + ClickHouse) share identical
7-pillar scoring, live web feed caching, non-destructive signal injection, and diff math.
"""

from __future__ import annotations

import json
import threading
import time
from datetime import UTC, datetime
from typing import Any

from shared import load_pincodes_by_code, load_pincodes_raw
from shared.live_signal_collectors import (
    collect_civic_news_signals,
    collect_market_competition_signals,
    collect_search_trends_signals,
    collect_weather_momentum_signals,
)
from shared.product_assortment import generate_synthetic_wms_inventory, score_product_ranges_for_pin
from shared.signal_envelope import (
    CANONICAL_SECTIONS,
    CONNECTOR_REGISTRY,
    SignalEnvelope,
    build_calendar_archetype_envelope,
    build_counterfactual_ml_envelope,
    build_signal_envelope,
    build_supply_circuit_breaker_envelope,
    parse_utc_timestamp,
    score_seven_pillar_signals,
)

_LOCK = threading.Lock()
_LIVE_CACHE_TTL_SEC = 600.0
_LIVE_WEB_CACHE: tuple[float, list[SignalEnvelope], dict[str, Any]] | None = None
_SIMULATED_OVERRIDES: dict[str, tuple[float, list[tuple[str, SignalEnvelope]]]] = {}
_OVERRIDE_TTL_SEC = 3600.0

SIMULATION_PRESETS: tuple[dict[str, Any], ...] = (
    {
        "preset_id": "heavy_rain_3h",
        "label": "3h Monsoon Front (+28mm)",
        "pillar_id": "weather_momentum",
        "connector_name": "geosurge-connector-weather",
        "source_tag": "LIVE_WEB",
        "description": "Injects an approaching 28.4mm 3-hour heavy rain surge into Pillar 1.",
    },
    {
        "preset_id": "power_cut_rss",
        "label": "Local Power Outage RSS",
        "pillar_id": "civic_disruption",
        "connector_name": "geosurge-connector-civic-news",
        "source_tag": "LIVE_WEB",
        "description": "Injects a 4-hour feeder outage civic alert into Pillar 2.",
    },
    {
        "preset_id": "dengue_flu_rss",
        "label": "Dengue / Flu Health Alert",
        "pillar_id": "civic_disruption",
        "connector_name": "geosurge-connector-civic-news",
        "source_tag": "LIVE_WEB",
        "description": "Injects a municipal vector-borne health advisory into Pillar 2.",
    },
    {
        "preset_id": "rival_eta_collapse",
        "label": "Rival ETA Collapse (44m)",
        "pillar_id": "market_competition",
        "connector_name": "geosurge-connector-market-pulse",
        "source_tag": "CAUSAL_SYNTHETIC",
        "description": "Rival delivery ETA spikes to 44m while Meta/Google CPM drops 18% (Pillar 4).",
    },
    {
        "preset_id": "stock_drop_veto",
        "label": "Drop Winner Stock < 15%",
        "pillar_id": "supply_circuit_breaker",
        "connector_name": "geosurge-connector-wms",
        "source_tag": "LIVE_DOCKER_OPS",
        "description": "Drops current winning section stock cover to 11% to trigger Pillar 7 VETO.",
    },
    {
        "preset_id": "custom_future_pillar",
        "label": "Plugin #12: Flight Delays",
        "pillar_id": "airport_flight_delays",
        "connector_name": "geosurge-connector-flight-delays",
        "source_tag": "LIVE_WEB",
        "description": "Demonstrates zero-touch auto-discovery of a brand-new signals.flight.delays topic.",
    },
)


def clear_seven_pillar_caches() -> None:
    """Clear live signal cache and simulated overrides (used by tests and hard resets)."""
    global _LIVE_WEB_CACHE
    with _LOCK:
        _LIVE_WEB_CACHE = None
        _SIMULATED_OVERRIDES.clear()


def _summarize_envelopes(envelopes: list[SignalEnvelope], now_utc: datetime) -> dict[str, Any]:
    by_tag: dict[str, int] = {}
    by_pillar: dict[str, int] = {}
    for env in envelopes:
        by_tag[env.source_tag] = by_tag.get(env.source_tag, 0) + 1
        by_pillar[env.signal_pillar] = by_pillar.get(env.signal_pillar, 0) + 1
    return {
        "refreshed_at_utc": now_utc.isoformat(),
        "total_envelopes": len(envelopes),
        "source_tag_counts": by_tag,
        "pillar_counts": by_pillar,
    }


def refresh_live_web_signals(
    *,
    allow_live_network: bool = True,
    now_utc: datetime | None = None,
) -> tuple[list[SignalEnvelope], dict[str, Any]]:
    """Collect fresh envelopes across Pillars 1–4 and populate the shared cache."""
    global _LIVE_WEB_CACHE
    ref = (now_utc or datetime.now(UTC)).astimezone(UTC)
    pins = load_pincodes_raw()

    weather_envelopes, weather_summary = collect_weather_momentum_signals(
        pins, now_utc=ref, allow_live_network=allow_live_network
    )
    envelopes: list[SignalEnvelope] = []
    envelopes.extend(weather_envelopes)
    envelopes.extend(collect_civic_news_signals(now_utc=ref, allow_live_network=allow_live_network))
    envelopes.extend(collect_search_trends_signals(now_utc=ref, allow_live_network=allow_live_network))
    envelopes.extend(collect_market_competition_signals(pins, weather_by_pin=weather_summary, now_utc=ref))

    meta = _summarize_envelopes(envelopes, ref)
    with _LOCK:
        _LIVE_WEB_CACHE = (time.time(), envelopes, meta)
    return list(envelopes), dict(meta)


def get_cached_live_web_envelopes(
    *,
    allow_live_network: bool = True,
    now_utc: datetime | None = None,
) -> tuple[list[SignalEnvelope], dict[str, Any]]:
    """Return cached live web envelopes or collect them on cache miss/expiry."""
    now_ts = time.time()
    with _LOCK:
        if _LIVE_WEB_CACHE is not None and (now_ts - _LIVE_WEB_CACHE[0]) < _LIVE_CACHE_TTL_SEC:
            return list(_LIVE_WEB_CACHE[1]), dict(_LIVE_WEB_CACHE[2])
    return refresh_live_web_signals(allow_live_network=allow_live_network, now_utc=now_utc)


def envelopes_from_clickhouse_rows(rows: list[dict[str, Any]]) -> list[SignalEnvelope]:
    """Convert `geosurge_olap.live_pillar_signals FINAL` rows into validated `SignalEnvelope`s."""
    converted: list[SignalEnvelope] = []
    for row in rows:
        try:
            raw_deltas = row.get("section_deltas_json") or "{}"
            deltas = json.loads(raw_deltas) if isinstance(raw_deltas, str) else dict(raw_deltas)
            raw_event_ts = row.get("event_ts_utc")
            raw_ingested_ts = row.get("ingested_at_utc")
            event_ts = parse_utc_timestamp(raw_event_ts) if raw_event_ts else None
            ingested_ts = parse_utc_timestamp(raw_ingested_ts) if raw_ingested_ts else None
            env = build_signal_envelope(
                connector_name=str(row.get("connector_name") or "geosurge-connector-unknown"),
                kafka_topic=str(row.get("kafka_topic") or "signals.custom"),
                signal_pillar=str(row.get("signal_pillar") or "custom"),
                event_key=str(row.get("event_key") or row.get("event_id") or "live"),
                city_id=str(row.get("city_id") or "ALL"),
                pin_code=str(row.get("pin_code") or "CITY_WIDE"),
                data_source=str(row.get("data_source") or "clickhouse:live_pillar_signals"),
                source_tag=str(row.get("source_tag") or "LIVE_DOCKER_OPS"),
                severity_score=float(row.get("severity_score") or 0.5),
                numeric_value=float(row.get("numeric_value") or 0.0),
                numeric_unit=str(row.get("numeric_unit") or "score"),
                headline_summary=str(row.get("headline_summary") or "Live ClickHouse signal"),
                section_deltas={str(k): float(v) for k, v in deltas.items() if isinstance(v, (int, float))},
                confidence=float(row.get("confidence") or 0.8),
                half_life_minutes=max(5, int(row.get("half_life_minutes") or 60)),
                event_ts_utc=event_ts,
                ingested_at_utc=ingested_ts,
                raw_payload=row.get("raw_json") or "{}",
            )
            converted.append(env)
        except Exception:
            continue
    return converted


def get_active_simulated_overrides(pin_code: str) -> list[tuple[str, SignalEnvelope]]:
    """Return active non-expired simulated signal overrides for a pin code."""
    with _LOCK:
        entry = _SIMULATED_OVERRIDES.get(pin_code)
        if not entry:
            return []
        expires_at, items = entry
        if time.time() > expires_at:
            _SIMULATED_OVERRIDES.pop(pin_code, None)
            return []
        return list(items)


def reset_simulated_signals(pin_code: str) -> None:
    """Remove all injected test signals for a pin code."""
    with _LOCK:
        _SIMULATED_OVERRIDES.pop(pin_code, None)


def inject_simulated_signal(
    *,
    pin_code: str,
    preset_id: str | None = None,
    target_section: str | None = None,
    custom_signal: dict[str, Any] | None = None,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Inject a real-time signal override into a pin's live 7-pillar stream."""
    pins_by_code = load_pincodes_by_code()
    meta = pins_by_code.get(pin_code)
    if meta is None:
        raise KeyError(f"Unknown pin_code: {pin_code}")
    city_id = str(meta["city_id"]).upper()
    ref = (now_utc or datetime.now(UTC)).astimezone(UTC)

    preset_key = (preset_id or "").strip().lower()
    if preset_key == "heavy_rain_3h":
        env = build_signal_envelope(
            connector_name="geosurge-connector-weather",
            kafka_topic="signals.weather.momentum",
            signal_pillar="weather_momentum",
            event_key=f"sim_heavy_rain_3h_{pin_code}",
            city_id=city_id,
            pin_code=pin_code,
            data_source="injected:open_meteo_3h_front",
            source_tag="LIVE_WEB",
            severity_score=0.94,
            numeric_value=28.4,
            numeric_unit="mm_3h_precip",
            headline_summary="Injected 3h Heavy Rain Front (+28.4mm approaching pin · 92% rain probability)",
            section_deltas={
                "RAINWEAR_UMBRELLA": 28.0,
                "HOT_FOOD_BEVERAGE": 24.5,
                "PHARMA_OTC_WELLNESS": 11.0,
                "COLD_DRINKS_ICE_CREAM": -8.0,
            },
            confidence=0.96,
            half_life_minutes=180,
            event_ts_utc=ref,
            ingested_at_utc=ref,
            raw_payload={"preset_id": preset_key, "precip_3h_mm": 28.4},
        )
        override_label = "3h Monsoon Front (+28mm)"
    elif preset_key == "power_cut_rss":
        env = build_signal_envelope(
            connector_name="geosurge-connector-civic-news",
            kafka_topic="signals.disruptions.news",
            signal_pillar="civic_disruption",
            event_key=f"sim_power_cut_rss_{pin_code}",
            city_id=city_id,
            pin_code=pin_code,
            data_source="injected:google_news_rss_outage",
            source_tag="LIVE_WEB",
            severity_score=0.92,
            numeric_value=4.0,
            numeric_unit="outage_hours",
            headline_summary=f"Google News RSS Alert: Unscheduled 4-hour feeder power outage impacting {meta['zone_name']}",
            section_deltas={
                "ELECTRONICS_ACCESSORIES": 27.0,
                "GROCERY_ESSENTIALS": 16.0,
                "COLD_DRINKS_ICE_CREAM": 12.5,
            },
            confidence=0.93,
            half_life_minutes=180,
            event_ts_utc=ref,
            ingested_at_utc=ref,
            raw_payload={"preset_id": preset_key, "outage_hours": 4},
        )
        override_label = "Local Power Outage RSS"
    elif preset_key == "dengue_flu_rss":
        env = build_signal_envelope(
            connector_name="geosurge-connector-civic-news",
            kafka_topic="signals.disruptions.news",
            signal_pillar="civic_disruption",
            event_key=f"sim_dengue_flu_rss_{pin_code}",
            city_id=city_id,
            pin_code=pin_code,
            data_source="injected:google_news_rss_health",
            source_tag="LIVE_WEB",
            severity_score=0.91,
            numeric_value=3.2,
            numeric_unit="case_surge_index",
            headline_summary=f"Civic Health Advisory: Seasonal dengue & viral flu spike reported across {city_id} wards",
            section_deltas={
                "PHARMA_OTC_WELLNESS": 29.5,
                "AIR_CARE_HEALTH": 19.0,
                "CLEANING_HOUSEHOLD": 11.5,
            },
            confidence=0.92,
            half_life_minutes=360,
            event_ts_utc=ref,
            ingested_at_utc=ref,
            raw_payload={"preset_id": preset_key, "advisory": "dengue_flu"},
        )
        override_label = "Dengue / Flu Health Alert"
    elif preset_key == "rival_eta_collapse":
        env = build_signal_envelope(
            connector_name="geosurge-connector-market-pulse",
            kafka_topic="signals.market.competition",
            signal_pillar="market_competition",
            event_key=f"sim_rival_eta_collapse_{pin_code}",
            city_id=city_id,
            pin_code=pin_code,
            data_source="injected:rival_eta_cpm_auction",
            source_tag="CAUSAL_SYNTHETIC",
            severity_score=0.90,
            numeric_value=44.0,
            numeric_unit="rival_eta_mins",
            headline_summary="Rival dark-store ETA collapsed to 44 min (ours 12 min) · Meta/Google CPM down 18%",
            section_deltas={
                "SNACKS_PARTY": 25.0,
                "HOT_FOOD_BEVERAGE": 20.5,
                "GROCERY_ESSENTIALS": 16.5,
            },
            confidence=0.89,
            half_life_minutes=90,
            event_ts_utc=ref,
            ingested_at_utc=ref,
            raw_payload={"preset_id": preset_key, "rival_eta_min": 44, "cpm_delta_pct": -18},
        )
        override_label = "Rival ETA Collapse (44m)"
    elif preset_key == "stock_drop_veto":
        veto_sec = (
            str(target_section).upper()
            if target_section and str(target_section).upper() in CANONICAL_SECTIONS
            else "HOT_FOOD_BEVERAGE"
        )
        env = build_signal_envelope(
            connector_name="geosurge-connector-wms",
            kafka_topic="signals.wms.inventory",
            signal_pillar="supply_circuit_breaker",
            event_key=f"sim_wms_veto_{veto_sec.lower()}",
            city_id=city_id,
            pin_code=pin_code,
            data_source="injected:wms_stock_circuit_breaker",
            source_tag="LIVE_DOCKER_OPS",
            severity_score=0.99,
            numeric_value=11.0,
            numeric_unit="stock_cover_pct",
            headline_summary=f"CIRCUIT BREAKER VETO: {veto_sec} stock cover dropped to 11% (<20% threshold) — pausing ad spend",
            section_deltas={veto_sec: -60.0},
            confidence=0.99,
            half_life_minutes=45,
            event_ts_utc=ref,
            ingested_at_utc=ref,
            raw_payload={"preset_id": preset_key, "vetoed_section": veto_sec, "stock_cover_pct": 11.0},
        )
        override_label = f"Stock Veto <15% ({veto_sec})"
    elif preset_key == "custom_future_pillar":
        env = build_signal_envelope(
            connector_name="geosurge-connector-flight-delays",
            kafka_topic="signals.flight.delays",
            signal_pillar="airport_flight_delays",
            event_key=f"sim_flight_delays_{pin_code}",
            city_id=city_id,
            pin_code=pin_code,
            data_source="plugin:aviation_delay_feed",
            source_tag="LIVE_WEB",
            severity_score=0.88,
            numeric_value=65.0,
            numeric_unit="avg_delay_mins",
            headline_summary="Auto-Discovered Source #12: 65-min departure delay wave impacting hotel & transit corridors",
            section_deltas={
                "PERSONAL_CARE_GROOMING": 24.0,
                "ELECTRONICS_ACCESSORIES": 21.0,
                "SNACKS_PARTY": 15.0,
            },
            confidence=0.91,
            half_life_minutes=120,
            event_ts_utc=ref,
            ingested_at_utc=ref,
            raw_payload={"preset_id": preset_key, "avg_delay_mins": 65},
        )
        override_label = "Plugin #12: Flight Delays"
    elif custom_signal:
        pillar = str(custom_signal.get("signal_pillar") or "custom_signal").strip()
        topic = str(custom_signal.get("kafka_topic") or f"signals.{pillar.replace('_', '.')}").strip()
        deltas_raw = custom_signal.get("section_deltas") or {}
        deltas = {str(k).upper(): float(v) for k, v in deltas_raw.items() if str(k).upper() in CANONICAL_SECTIONS}
        env = build_signal_envelope(
            connector_name=str(custom_signal.get("connector_name") or f"geosurge-connector-{pillar.replace('_', '-')}"),
            kafka_topic=topic,
            signal_pillar=pillar,
            event_key=str(custom_signal.get("event_key") or f"custom_{pillar}_{pin_code}"),
            city_id=city_id,
            pin_code=pin_code,
            data_source=str(custom_signal.get("data_source") or "custom:injected_envelope"),
            source_tag=str(custom_signal.get("source_tag") or "LIVE_WEB").upper(),
            severity_score=float(custom_signal.get("severity_score") or 0.85),
            numeric_value=float(custom_signal.get("numeric_value") or 1.0),
            numeric_unit=str(custom_signal.get("numeric_unit") or "score"),
            headline_summary=str(custom_signal.get("headline_summary") or f"Custom signal on {topic}"),
            section_deltas=deltas,
            confidence=float(custom_signal.get("confidence") or 0.9),
            half_life_minutes=int(custom_signal.get("half_life_minutes") or 120),
            event_ts_utc=ref,
            ingested_at_utc=ref,
            raw_payload=custom_signal,
        )
        override_label = f"Custom: {pillar}"
    else:
        raise ValueError(f"Unknown preset_id '{preset_id}'. Valid presets: {[p['preset_id'] for p in SIMULATION_PRESETS]}")

    with _LOCK:
        existing_entry = _SIMULATED_OVERRIDES.get(pin_code)
        items = list(existing_entry[1]) if existing_entry and time.time() <= existing_entry[0] else []
        # Replace same event_key cleanly so repeated clicks update timestamp instead of duplicating
        items = [(lbl, e) for lbl, e in items if e.event_key != env.event_key]
        items.append((override_label, env))
        _SIMULATED_OVERRIDES[pin_code] = (time.time() + _OVERRIDE_TTL_SEC, items)

    return {
        "status": "injected",
        "pin_code": pin_code,
        "preset_id": preset_key or "custom",
        "override_label": override_label,
        "event_key": env.event_key,
        "signal_pillar": env.signal_pillar,
        "kafka_topic": env.kafka_topic,
    }


def _compute_stock_cover_by_section(wms_rows: list[dict[str, Any]]) -> dict[str, float]:
    buckets: dict[str, list[float]] = {}
    for row in wms_rows:
        cat = str(row.get("sku_category") or "").upper()
        if cat not in CANONICAL_SECTIONS:
            continue
        status_str = str(row.get("stock_status") or "").upper()
        avail = float(row.get("available_qty", 0) or 0.0)
        if status_str == "OUT_OF_STOCK" or avail <= 0.0:
            pct = 0.0
        elif status_str == "OVERSTOCK_NEAR_EXPIRY":
            pct = 92.0
        elif status_str in ("HEALTHY", "IN_STOCK", "OPTIMAL"):
            pct = min(98.0, max(74.0, 68.0 + avail * 0.25))
        elif status_str == "LOW_STOCK":
            # Quick-commerce dark stores replenish every 12-24h; only <8 units is critical veto
            pct = round(min(70.0, max(12.0, (avail / 55.0) * 78.0)), 1)
        else:
            days_cover = float(row.get("days_of_cover", 0.75) or 0.0)
            pct = min(100.0, max(15.0, (days_cover / 1.2) * 85.0))
        buckets.setdefault(cat, []).append(pct)
    return {
        sec: round(sum(vals) / len(vals), 1)
        for sec, vals in buckets.items()
        if vals
    }


def compute_conclusion_diff(baseline: dict[str, Any], current: dict[str, Any]) -> dict[str, Any]:
    """Compare live baseline conclusion vs. current conclusion after real-time signal injections."""
    return {
        "has_active_overrides": bool(current.get("active_overrides")),
        "winner_changed": baseline["winner_section"] != current["winner_section"],
        "baseline_winner_section": baseline["winner_section"],
        "current_winner_section": current["winner_section"],
        "baseline_winner_score": baseline["winner_score"],
        "current_winner_score": current["winner_score"],
        "score_delta": round(float(current["winner_score"]) - float(baseline["winner_score"]), 1),
        "baseline_demand_lift_pct": baseline["demand_lift_pct"],
        "current_demand_lift_pct": current["demand_lift_pct"],
        "demand_lift_delta_pct": round(
            float(current["demand_lift_pct"]) - float(baseline["demand_lift_pct"]), 1
        ),
        "baseline_budget_multiplier": baseline["budget_multiplier"],
        "current_budget_multiplier": current["budget_multiplier"],
        "budget_multiplier_delta": round(
            float(current["budget_multiplier"]) - float(baseline["budget_multiplier"]), 2
        ),
        "deciding_pillar": current["deciding_pillar"],
        "circuit_breaker_triggered": bool(current.get("circuit_breaker_triggered")),
    }


def evaluate_seven_pillar_for_pin(
    *,
    pin_code: str,
    now_utc: datetime | None = None,
    weather_override: dict[str, float] | None = None,
    wms_rows: list[dict[str, Any]] | None = None,
    score_row: dict[str, Any] | None = None,
    clickhouse_envelopes: list[SignalEnvelope] | None = None,
    allow_live_network: bool = True,
) -> dict[str, Any]:
    """Evaluate the full 7-pillar (+ auto-discovered) waterfall, stream inspector, and conclusion diff."""
    pins_by_code = load_pincodes_by_code()
    meta = pins_by_code.get(pin_code)
    if meta is None:
        raise KeyError(f"Unknown pin_code: {pin_code}")

    ref = (now_utc or datetime.now(UTC)).astimezone(UTC)
    city_id = str(meta["city_id"]).upper()
    zone_name = str(meta["zone_name"])

    # 1. Gather Pillars 1–4 from ClickHouse live_pillar_signals (Docker) or direct collectors (Preview)
    if clickhouse_envelopes:
        live_envelopes = list(clickhouse_envelopes)
        pipeline_mode = "docker_clickhouse_live"
        feed_meta = _summarize_envelopes(live_envelopes, ref)
    else:
        live_envelopes, feed_meta = get_cached_live_web_envelopes(
            allow_live_network=allow_live_network,
            now_utc=ref,
        )
        pipeline_mode = "live_web_collectors_direct"

    # 2. Compute baseline assortment & deterministic Pillars 5, 6, 7
    effective_wms = wms_rows if wms_rows is not None else generate_synthetic_wms_inventory(pin_code, city_id, ref)
    precip_mm = float((weather_override or score_row or {}).get("precip_mm", 2.0) or 0.0)
    apparent_temp_c = float((weather_override or score_row or {}).get("apparent_temp_c", (score_row or {}).get("temp_c", 29.0)) or 29.0)
    us_aqi = float((weather_override or score_row or {}).get("us_aqi", 82.0) or 82.0)

    legacy_eval = score_product_ranges_for_pin(
        pin_code=pin_code,
        city_id=city_id,
        now_utc=ref,
        precip_mm=precip_mm,
        apparent_temp_c=apparent_temp_c,
        us_aqi=us_aqi,
        wms_inventory=effective_wms,
    )
    recs = legacy_eval.get("recommendations") or []
    base_scores = {
        str(r["sku_category"]): round(max(8.0, min(28.0, float(r.get("composite_score", 45.0)) * 0.28)), 1)
        for r in recs
        if str(r.get("sku_category")) in CANONICAL_SECTIONS
    }
    primary_hint = str(recs[0]["sku_category"]) if recs else "GROCERY_ESSENTIALS"
    spike_score = float((score_row or {}).get("spike_score", recs[0].get("composite_score", 62.0) if recs else 62.0))
    exogenous_lift = float((score_row or {}).get("exogenous_lift_pct", max(8.0, (spike_score - 45.0) * 0.72)))
    primary_driver = str((score_row or {}).get("primary_driver") or (recs[0].get("primary_reason", "weather_context") if recs else "weather_context"))

    pillar_5_ml = build_counterfactual_ml_envelope(
        pin_code=pin_code,
        city_id=city_id,
        spike_score=spike_score,
        exogenous_lift_pct=exogenous_lift,
        primary_category_hint=primary_hint,
        primary_driver=primary_driver,
        now_utc=ref,
    )
    pillar_6_cal = build_calendar_archetype_envelope(
        pin_code=pin_code,
        city_id=city_id,
        zone_name=zone_name,
        now_utc=ref,
    )
    traffic_sig = (legacy_eval.get("signals") or {}).get("road_traffic") or {}
    congestion = float(traffic_sig.get("congestion_ratio", 0.35) or 0.35)
    dark_store_eta_min = round(11.0 + congestion * 16.0, 1)
    stock_cover_map = _compute_stock_cover_by_section(effective_wms)
    pillar_7_supply = build_supply_circuit_breaker_envelope(
        pin_code=pin_code,
        city_id=city_id,
        stock_cover_pct_by_section=stock_cover_map,
        dark_store_eta_min=dark_store_eta_min,
        now_utc=ref,
    )

    baseline_envelopes = [*live_envelopes, pillar_5_ml, pillar_6_cal, pillar_7_supply]
    baseline_result = score_seven_pillar_signals(
        pin_code=pin_code,
        city_id=city_id,
        envelopes=baseline_envelopes,
        now_utc=ref,
        base_section_scores=base_scores,
        active_overrides=[],
    )

    overrides = get_active_simulated_overrides(pin_code)
    if overrides:
        override_labels = [lbl for lbl, _ in overrides]
        override_envelopes = [env for _, env in overrides]
        current_result = score_seven_pillar_signals(
            pin_code=pin_code,
            city_id=city_id,
            envelopes=[*baseline_envelopes, *override_envelopes],
            now_utc=ref,
            base_section_scores=base_scores,
            active_overrides=override_labels,
        )
    else:
        current_result = baseline_result

    conclusion_diff = compute_conclusion_diff(baseline_result, current_result)

    return {
        **current_result,
        "zone_name": zone_name,
        "cohort": str(meta["cohort"]),
        "pipeline_mode": pipeline_mode,
        "feed_refresh_meta": feed_meta,
        "conclusion_diff": conclusion_diff,
        "available_presets": list(SIMULATION_PRESETS),
        "connector_registry": list(CONNECTOR_REGISTRY),
    }
