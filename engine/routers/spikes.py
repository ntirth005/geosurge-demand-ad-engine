"""Routers for live demand spikes and 30-pin geospatial heatmap."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, Depends, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from engine.config import EngineSettings, get_settings
from engine.db.analytics_repo import (
    AnalyticsRepository,
    build_fallback_pin_score,
    parse_top_drivers,
)
from engine.db.models import GeoHoldoutAssignment, PinCodeState
from engine.db.postgres import get_db_session
from engine.services.hysteresis import evaluate_supply_status
from shared import load_pincodes_raw

router = APIRouter(prefix="/api/v1", tags=["Spikes & Heatmap"])


async def _load_joined_pin_views(
    session: AsyncSession,
    settings: EngineSettings,
    *,
    city_id: str = "ALL",
    horizon_offset_h: int = 0,
) -> list[dict[str, Any]]:
    repo = AnalyticsRepository(settings)
    score_rows = await repo.fetch_latest_demand_scores(
        session, city_id=city_id, horizon_offset_h=horizon_offset_h
    )
    hot_orders_map = await repo.fetch_hot_orders_15m(session)

    assignments = {
        a.pin_code: a
        for a in (await session.execute(select(GeoHoldoutAssignment))).scalars().all()
    }
    states = {
        s.pin_code: s
        for s in (await session.execute(select(PinCodeState))).scalars().all()
    }
    scores_by_pin = {str(r["pin_code"]): r for r in score_rows}
    now_utc = datetime.now(timezone.utc)

    # Guarantee all 30 (or city-filtered) pins appear even before first ML scoring run
    target_city = city_id.upper() if city_id and city_id.upper() != "ALL" else None
    pin_codes = [
        str(p["pin_code"])
        for p in load_pincodes_raw()
        if target_city is None or str(p["city_id"]).upper() == target_city
    ]

    merged: list[dict[str, Any]] = []
    for pin in pin_codes:
        score = scores_by_pin.get(pin) or build_fallback_pin_score(pin)
        assign = assignments.get(pin)
        state = states.get(pin)
        hot_15m = int(hot_orders_map.get(pin, 0))

        if assign is not None and state is not None:
            supply = evaluate_supply_status(
                assignment=assign,
                state=state,
                hot_orders_15m=hot_15m,
                now_utc=now_utc,
                telemetry_ttl_minutes=settings.supply_telemetry_ttl_minutes,
            )
            current_state = state.current_state
            active_multiplier = float(state.active_multiplier)
            active_sku_theme = state.active_sku_theme
            util_pct = supply.effective_utilization_pct
            eta_min = supply.effective_rider_eta_min
            unserviceable = supply.effective_unserviceable
        else:
            current_state = "IDLE"
            active_multiplier = 1.0
            active_sku_theme = None
            util_pct = 0.0
            eta_min = 15
            unserviceable = False

        merged.append(
            {
                **score,
                "spike_score": round(float(score["spike_score"]), 2),
                "exogenous_lift_pct": round(float(score["exogenous_lift_pct"]), 2),
                "recommended_multiplier": round(float(score["recommended_multiplier"]), 2),
                "predicted_orders": round(float(score["predicted_orders"]), 2),
                "counterfactual_baseline_orders": round(
                    float(score["counterfactual_baseline_orders"]), 2
                ),
                "current_state": current_state,
                "active_multiplier": round(active_multiplier, 2),
                "active_sku_theme": active_sku_theme,
                "top_drivers": parse_top_drivers(score.get("top_drivers_json")),
                "hot_orders_15m": hot_15m,
                "live_capacity_utilization_pct": util_pct,
                "live_rider_eta_min": eta_min,
                "is_store_unserviceable": unserviceable,
            }
        )

    merged.sort(key=lambda item: (-item["spike_score"], item["pin_code"]))
    return merged


@router.get("/spikes/live")
async def get_live_spikes(
    city_id: str = Query(default="ALL"),
    min_score: float = Query(default=0.0, ge=0.0, le=100.0),
    limit: int = Query(default=30, ge=1, le=100),
    session: AsyncSession = Depends(get_db_session),
    settings: EngineSettings = Depends(get_settings),
) -> dict[str, Any]:
    """Ranked live pin-code surge feed joining demand scores, hot velocity & Postgres state."""
    items = await _load_joined_pin_views(session, settings, city_id=city_id, horizon_offset_h=0)
    filtered = [item for item in items if item["spike_score"] >= min_score][:limit]
    return {"items": filtered}


@router.get("/geo/heatmap")
async def get_geo_heatmap(
    city_id: str = Query(default="ALL"),
    horizon_offset_h: int = Query(default=0, ge=0, le=23),
    session: AsyncSession = Depends(get_db_session),
    settings: EngineSettings = Depends(get_settings),
) -> dict[str, Any]:
    """Geospatial choropleth/bubble payload across all 30 Indian metro pin codes."""
    pins = await _load_joined_pin_views(
        session, settings, city_id=city_id, horizon_offset_h=horizon_offset_h
    )
    return {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "pins": pins,
    }
