"""Human-in-the-loop Boost Approvals Queue (`APPROVAL_REQUIRED` mode)."""

from __future__ import annotations

from datetime import datetime
from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from engine.config import EngineSettings, get_settings
from engine.db.analytics_repo import AnalyticsRepository
from engine.db.models import PendingBoostApproval
from engine.db.postgres import get_db_session, get_session_factory
from engine.security import verify_approval_callback_auth
from engine.services.dispatcher import WebhookDispatcher
from engine.services.hysteresis import process_approval_decision
from shared.schemas import ApprovalDecisionRequest

router = APIRouter(prefix="/api/v1/approvals", tags=["Approvals"])


class PendingApprovalOut(BaseModel):
    approval_id: UUID
    pin_code: str
    city_id: str
    rule_id: UUID | None
    platform: str
    sku_theme: str
    proposed_multiplier: float
    spike_score: float
    primary_driver: str
    projected_hourly_spend_inr: float
    status: str
    expires_at_utc: datetime
    decided_by: str | None
    decided_at_utc: datetime | None
    created_at_utc: datetime


def _approval_to_out(row: PendingBoostApproval) -> PendingApprovalOut:
    return PendingApprovalOut(
        approval_id=row.approval_id,
        pin_code=row.pin_code,
        city_id=row.city_id,
        rule_id=row.rule_id,
        platform=row.platform,
        sku_theme=row.sku_theme,
        proposed_multiplier=float(row.proposed_multiplier),
        spike_score=float(row.spike_score),
        primary_driver=row.primary_driver,
        projected_hourly_spend_inr=float(row.projected_hourly_spend_inr),
        status=row.status,
        expires_at_utc=row.expires_at_utc,
        decided_by=row.decided_by,
        decided_at_utc=row.decided_at_utc,
        created_at_utc=row.created_at_utc,
    )


@router.get("")
async def list_approvals(
    status_filter: str = Query(default="PENDING", alias="status"),
    city_id: str = Query(default="ALL"),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, list[PendingApprovalOut]]:
    """List pending or recent human-in-the-loop boost proposals."""
    stmt = select(PendingBoostApproval).order_by(PendingBoostApproval.created_at_utc.desc())
    if status_filter and status_filter.upper() != "ALL":
        stmt = stmt.where(PendingBoostApproval.status == status_filter.upper())
    if city_id and city_id.upper() != "ALL":
        stmt = stmt.where(PendingBoostApproval.city_id == city_id.upper())
    rows = (await session.execute(stmt)).scalars().all()
    return {"items": [_approval_to_out(r) for r in rows]}


@router.post("/{approval_id}/decision")
async def decide_approval(
    approval_id: UUID,
    request: Request,
    settings: EngineSettings = Depends(get_settings),
) -> Any:
    """Approve or reject a queued boost proposal via `X-API-Key` or signed callback."""
    raw_body = await request.body()
    verify_approval_callback_auth(
        request=request,
        raw_body=raw_body,
        approval_id=str(approval_id),
        settings=settings,
    )

    try:
        payload = ApprovalDecisionRequest.model_validate_json(raw_body)
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"Invalid approval decision payload: {exc}",
        ) from exc

    embedded_app = getattr(request.app.state, "embedded_sandbox_app", None)
    dispatcher = WebhookDispatcher(settings, embedded_sandbox_app=embedded_app)

    try:
        approval, http_code = await process_approval_decision(
            get_session_factory(),
            approval_id=approval_id,
            decision=payload.decision,
            decided_by=payload.decided_by,
            settings=settings,
            analytics_repo=AnalyticsRepository(settings),
            dispatcher=dispatcher,
        )
    except LookupError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    except PermissionError as exc:
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc

    if http_code == 410:
        raise HTTPException(
            status_code=status.HTTP_410_GONE,
            detail="Approval proposal has expired.",
        )
    return _approval_to_out(approval)
