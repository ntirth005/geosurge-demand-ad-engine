"""REST router for multi-factor product range recommendations & signal fusion."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.ext.asyncio import AsyncSession

from engine.config import EngineSettings, get_settings
from engine.db.analytics_repo import AnalyticsRepository
from engine.db.postgres import get_db_session
from engine.services.assortment_service import (
    evaluate_city_assortment,
    evaluate_pin_assortment,
    get_data_source_status,
)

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
    now_utc = datetime.now(timezone.utc)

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
            now_utc=datetime.now(timezone.utc),
            include_full_wms=True,
        )
    except KeyError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)
        ) from exc


@router.get("/data-sources")
async def list_assortment_data_sources(
    settings: EngineSettings = Depends(get_settings),
) -> dict[str, Any]:
    """Return external API vs synthetic signal availability and active runtime mode."""
    return {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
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
