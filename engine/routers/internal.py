"""Internal service-to-service endpoints protected by `X-Internal-Token`."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Request
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from engine.config import EngineSettings, get_settings
from engine.db.analytics_repo import AnalyticsRepository
from engine.db.models import PinCodeState
from engine.db.postgres import get_db_session, get_session_factory
from engine.security import require_internal_token
from engine.services.dispatcher import WebhookDispatcher
from engine.services.hysteresis import evaluate_all_pins

router = APIRouter(
    prefix="/internal",
    tags=["Internal"],
    dependencies=[Depends(require_internal_token)],
)


@router.post("/evaluate-now")
async def internal_evaluate_now(
    request: Request,
    settings: EngineSettings = Depends(get_settings),
) -> dict[str, Any]:
    """Trigger immediate hysteresis evaluation pass (invoked by Airflow / demo harness)."""
    embedded_app = getattr(request.app.state, "embedded_sandbox_app", None)
    dispatcher = WebhookDispatcher(settings, embedded_sandbox_app=embedded_app)
    return await evaluate_all_pins(
        get_session_factory(),
        settings=settings,
        analytics_repo=AnalyticsRepository(settings),
        dispatcher=dispatcher,
    )


@router.get("/active-boosts")
async def internal_active_boosts(
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, float]:
    """Return `{pin_code: active_multiplier}` for all currently `BOOST_ACTIVE` pins."""
    rows = (
        await session.execute(
            select(PinCodeState).where(PinCodeState.current_state == "BOOST_ACTIVE")
        )
    ).scalars().all()
    return {row.pin_code: float(row.active_multiplier) for row in rows}
