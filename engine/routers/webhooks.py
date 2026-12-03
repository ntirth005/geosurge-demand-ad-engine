"""Webhook audit trail, replay, and Ad Sandbox campaign proxy."""

from __future__ import annotations

from datetime import datetime
from typing import Any
from uuid import UUID

import httpx
from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from pydantic import BaseModel
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from engine.config import EngineSettings, get_settings
from engine.db.models import SandboxAdCampaign, WebhookAuditLog
from engine.db.postgres import get_db_session, get_session_factory
from engine.rate_limit import limiter
from engine.security import require_api_write_key
from engine.services.dispatcher import WebhookDispatcher

router = APIRouter(prefix="/api/v1/webhooks", tags=["Webhooks & Audit"])


class WebhookAuditOut(BaseModel):
    log_id: UUID
    idempotency_key: UUID
    pin_code: str
    city_id: str
    cohort: str
    rule_id: UUID | None
    platform: str
    sku_theme: str
    action: str
    spike_score: float
    applied_multiplier: float
    request_payload: dict[str, Any]
    hmac_signature: str | None
    http_status: int | None
    response_body: dict[str, Any] | None
    attempt_count: int
    delivery_status: str
    latency_ms: int | None
    created_at_utc: datetime


class WebhookReplayRequest(BaseModel):
    log_id: UUID


def _audit_to_out(row: WebhookAuditLog) -> WebhookAuditOut:
    return WebhookAuditOut(
        log_id=row.log_id,
        idempotency_key=row.idempotency_key,
        pin_code=row.pin_code,
        city_id=row.city_id,
        cohort=row.cohort,
        rule_id=row.rule_id,
        platform=row.platform,
        sku_theme=row.sku_theme,
        action=row.action,
        spike_score=float(row.spike_score),
        applied_multiplier=float(row.applied_multiplier),
        request_payload=row.request_payload or {},
        hmac_signature=row.hmac_signature,
        http_status=row.http_status,
        response_body=row.response_body,
        attempt_count=int(row.attempt_count),
        delivery_status=row.delivery_status,
        latency_ms=row.latency_ms,
        created_at_utc=row.created_at_utc,
    )


@router.get("/logs")
async def list_webhook_logs(
    city_id: str | None = Query(default=None),
    action: str | None = Query(default=None),
    delivery_status: str | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=500),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    """Return paginated webhook & suppression audit trail ordered newest first."""
    base = select(WebhookAuditLog)
    count_stmt = select(func.count()).select_from(WebhookAuditLog)
    if city_id and city_id.upper() != "ALL":
        base = base.where(WebhookAuditLog.city_id == city_id.upper())
        count_stmt = count_stmt.where(WebhookAuditLog.city_id == city_id.upper())
    if action and action.upper() != "ALL":
        base = base.where(WebhookAuditLog.action == action.upper())
        count_stmt = count_stmt.where(WebhookAuditLog.action == action.upper())
    if delivery_status and delivery_status.upper() != "ALL":
        base = base.where(WebhookAuditLog.delivery_status == delivery_status.upper())
        count_stmt = count_stmt.where(
            WebhookAuditLog.delivery_status == delivery_status.upper()
        )

    total = int(await session.scalar(count_stmt) or 0)
    rows = (
        await session.execute(
            base.order_by(WebhookAuditLog.created_at_utc.desc()).limit(limit)
        )
    ).scalars().all()
    return {"total": total, "items": [_audit_to_out(r) for r in rows]}


@router.post("/replay", dependencies=[Depends(require_api_write_key)])
@limiter.limit("10/minute")
async def replay_failed_webhook(
    request: Request,
    payload: WebhookReplayRequest,
    session: AsyncSession = Depends(get_db_session),
    settings: EngineSettings = Depends(get_settings),
) -> WebhookAuditOut:
    """Re-dispatch a `FAILED` or `PENDING` outbound webhook keeping original `idempotency_key`."""
    row = await session.get(WebhookAuditLog, payload.log_id)
    if row is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND, detail="Webhook audit log not found."
        )
    if row.action not in ("BOOST_START", "BOOST_RESET"):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Only outbound BOOST_START / BOOST_RESET entries can be replayed.",
        )

    embedded_app = getattr(request.app.state, "embedded_sandbox_app", None)
    dispatcher = WebhookDispatcher(settings, embedded_sandbox_app=embedded_app)
    await dispatcher.dispatch_audit_log(get_session_factory(), row.log_id)

    await session.refresh(row)
    return _audit_to_out(row)


@router.get("/sandbox-campaigns")
async def get_sandbox_campaigns(
    request: Request,
    session: AsyncSession = Depends(get_db_session),
    settings: EngineSettings = Depends(get_settings),
) -> dict[str, Any]:
    """Proxy `ad-sandbox/sandbox/campaigns` (or read local sandbox table in embedded mode)."""
    if not settings.cloud_lite_embed_sandbox:
        target = f"{settings.ad_sandbox_url.rstrip('/')}/sandbox/campaigns"
        try:
            async with httpx.AsyncClient(timeout=2.5) as client:
                resp = await client.get(target)
                resp.raise_for_status()
                return resp.json()
        except Exception:
            pass

    rows = (
        await session.execute(
            select(SandboxAdCampaign).order_by(
                SandboxAdCampaign.pin_code.asc(), SandboxAdCampaign.platform.asc()
            )
        )
    ).scalars().all()
    return {
        "campaigns": [
            {
                "campaign_key": c.campaign_key,
                "platform": c.platform,
                "pin_code": c.pin_code,
                "external_adset_id": c.external_adset_id,
                "sku_theme": c.sku_theme,
                "base_budget_paise": int(c.base_budget_paise),
                "current_budget_paise": int(c.current_budget_paise),
                "current_multiplier": float(c.current_multiplier),
                "last_idempotency_key": (
                    str(c.last_idempotency_key) if c.last_idempotency_key else None
                ),
                "last_signature_verified": bool(c.last_signature_verified),
                "updated_at_utc": c.updated_at_utc.isoformat(),
            }
            for c in rows
        ]
    }
