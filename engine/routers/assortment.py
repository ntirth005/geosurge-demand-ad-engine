"""REST router for multi-factor product range recommendations & signal fusion."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.ext.asyncio import AsyncSession

from engine.config import EngineSettings, get_settings
from engine.db.analytics_repo import AnalyticsRepository
from engine.db.postgres import get_db_session
from engine.services.assortment_service import (
    evaluate_city_assortment,
    evaluate_pin_assortment,
    evaluate_pin_seven_pillar,
    get_data_source_status,
)
from shared.seven_pillar_runtime import (
    SIMULATION_PRESETS,
    inject_simulated_signal,
    refresh_live_web_signals,
    reset_simulated_signals,
)
from shared.signal_envelope import CONNECTOR_REGISTRY

router = APIRouter(prefix="/api/v1/assortment", tags=["Product Assortment & Signals"])


@router.get("/recommendations")
async def get_assortment_recommendations(
    city_id: str = Query(default="ALL"),
    pin_code: str | None = Query(default=None, pattern=r"^\d{6}$"),
    session: AsyncSession = Depends(get_db_session),
    settings: EngineSettings = Depends(get_settings),
) -> dict[str, Any]:
    """Return ranked product ranges, WMS stock gates, and cross-sell bundles per pin."""
    repo = AnalyticsRepository(settings)
    score_rows = await repo.fetch_latest_demand_scores(session, city_id=city_id)
    scores_by_pin = {str(r["pin_code"]): r for r in score_rows}
    now_utc = datetime.now(UTC)

    if pin_code is not None:
        try:
            item = evaluate_pin_assortment(
                pin_code=pin_code,
                settings=settings,
                score_row=scores_by_pin.get(pin_code),
                now_utc=now_utc,
                include_full_wms=True,
            )
        except KeyError as exc:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)
            ) from exc
        return {"generated_at_utc": now_utc.isoformat(), "items": [item]}

    items = evaluate_city_assortment(
        city_id=city_id,
        settings=settings,
        scores_by_pin=scores_by_pin,
        now_utc=now_utc,
    )
    return {
        "generated_at_utc": now_utc.isoformat(),
        "city_id": city_id.upper(),
        "count": len(items),
        "items": items,
    }


@router.get("/signals/{pin_code}")
async def get_pin_signals_breakdown(
    pin_code: str,
    session: AsyncSession = Depends(get_db_session),
    settings: EngineSettings = Depends(get_settings),
) -> dict[str, Any]:
    """Return full 7-factor telemetry (Weather, Sports, Traffic, WMS, POS Basket, Clickstream, Nearby POIs)."""
    repo = AnalyticsRepository(settings)
    score_rows = await repo.fetch_latest_demand_scores(session, city_id="ALL")
    scores_by_pin = {str(r["pin_code"]): r for r in score_rows}
    try:
        return evaluate_pin_assortment(
            pin_code=pin_code,
            settings=settings,
            score_row=scores_by_pin.get(pin_code),
            now_utc=datetime.now(UTC),
            include_full_wms=True,
        )
    except KeyError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)
        ) from exc


@router.get("/seven-pillar/{pin_code}")
async def get_pin_seven_pillar_impact(
    pin_code: str,
    session: AsyncSession = Depends(get_db_session),
    settings: EngineSettings = Depends(get_settings),
) -> dict[str, Any]:
    """Return live 7-pillar (+ auto-discovered) signal waterfall, stream inspector, and conclusion diff."""
    repo = AnalyticsRepository(settings)
    score_rows = await repo.fetch_latest_demand_scores(session, city_id="ALL")
    scores_by_pin = {str(r["pin_code"]): r for r in score_rows}
    try:
        return evaluate_pin_seven_pillar(
            pin_code=pin_code,
            settings=settings,
            score_row=scores_by_pin.get(pin_code),
            now_utc=datetime.now(UTC),
        )
    except KeyError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)
        ) from exc


@router.get("/connectors")
async def list_isolated_connectors() -> dict[str, Any]:
    """Return the 11 isolated per-provider Docker connector registry and real-time simulation presets."""
    return {
        "connector_count": len(CONNECTOR_REGISTRY),
        "connectors": list(CONNECTOR_REGISTRY),
        "simulation_presets": list(SIMULATION_PRESETS),
    }


@router.post("/refresh-live-signals")
async def post_refresh_live_signals(
    body: dict[str, Any] | None = None,
    session: AsyncSession = Depends(get_db_session),
    settings: EngineSettings = Depends(get_settings),
) -> dict[str, Any]:
    """Force-refresh live Open-Meteo, Google News RSS, and Google Trends RSS collectors."""
    _, meta = refresh_live_web_signals(allow_live_network=settings.app_env != "test")
    response: dict[str, Any] = {"status": "refreshed", **meta}
    pin_code = str((body or {}).get("pin_code") or "").strip()
    if pin_code:
        repo = AnalyticsRepository(settings)
        score_rows = await repo.fetch_latest_demand_scores(session, city_id="ALL")
        scores_by_pin = {str(r["pin_code"]): r for r in score_rows}
        try:
            response["seven_pillar"] = evaluate_pin_seven_pillar(
                pin_code=pin_code,
                settings=settings,
                score_row=scores_by_pin.get(pin_code),
                now_utc=datetime.now(UTC),
            )
        except KeyError:
            pass
    return response


@router.post("/simulate-signal")
async def post_simulate_signal(
    body: dict[str, Any],
    session: AsyncSession = Depends(get_db_session),
    settings: EngineSettings = Depends(get_settings),
) -> dict[str, Any]:
    """Inject or reset a real-time signal override to inspect live conclusion changes."""
    pin_code = str(body.get("pin_code") or "").strip()
    if not pin_code:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="pin_code is required")

    repo = AnalyticsRepository(settings)
    score_rows = await repo.fetch_latest_demand_scores(session, city_id="ALL")
    scores_by_pin = {str(r["pin_code"]): r for r in score_rows}

    try:
        if body.get("reset"):
            reset_simulated_signals(pin_code)
            evaluated = evaluate_pin_seven_pillar(
                pin_code=pin_code,
                settings=settings,
                score_row=scores_by_pin.get(pin_code),
                now_utc=datetime.now(UTC),
            )
            return {"status": "reset", "pin_code": pin_code, "seven_pillar": evaluated}

        target_section = body.get("target_section")
        if str(body.get("preset_id") or "").strip().lower() == "stock_drop_veto" and not target_section:
            pre_eval = evaluate_pin_seven_pillar(
                pin_code=pin_code,
                settings=settings,
                score_row=scores_by_pin.get(pin_code),
                now_utc=datetime.now(UTC),
            )
            target_section = pre_eval["winner_section"]

        meta = inject_simulated_signal(
            pin_code=pin_code,
            preset_id=body.get("preset_id"),
            target_section=target_section,
            custom_signal=body.get("custom_signal"),
        )
        evaluated = evaluate_pin_seven_pillar(
            pin_code=pin_code,
            settings=settings,
            score_row=scores_by_pin.get(pin_code),
            now_utc=datetime.now(UTC),
        )
        return {**meta, "seven_pillar": evaluated}
    except (KeyError, ValueError) as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc)) from exc


@router.get("/data-sources")
async def list_assortment_data_sources(
    settings: EngineSettings = Depends(get_settings),
) -> dict[str, Any]:
    """Return external API vs synthetic signal availability and active runtime mode."""
    return {
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "sources": get_data_source_status(settings),
    }


@router.get("/catalog")
async def list_product_catalog() -> dict[str, Any]:
    """Return the full 13-category (sku_theme) x 39-subcategory (sku_subgroup) catalog."""
    from dataclasses import asdict

    from shared.product_assortment import PRODUCT_CATALOG, SKU_CATEGORIES, SKU_SUBGROUPS

    return {
        "total_categories": len(SKU_CATEGORIES),
        "total_subgroups": len(SKU_SUBGROUPS),
        "categories": list(SKU_CATEGORIES),
        "items": [asdict(sku) for sku in PRODUCT_CATALOG],
    }
