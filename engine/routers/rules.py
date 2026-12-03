"""Hysteresis Ad-Trigger Rule CRUD and UI-safe evaluation trigger."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Any, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from engine.config import EngineSettings, get_settings
from engine.db.analytics_repo import AnalyticsRepository
from engine.db.models import AdRule, PendingBoostApproval, PinCodeState
from engine.db.postgres import get_db_session, get_session_factory
from engine.rate_limit import limiter
from engine.security import require_api_write_key, require_not_readonly_demo
from engine.services.dispatcher import WebhookDispatcher
from engine.services.hysteresis import evaluate_all_pins
from shared.schemas import AdRuleCreate

router = APIRouter(prefix="/api/v1/rules", tags=["Hysteresis Rules"])


class AdRuleUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str | None = Field(default=None, min_length=3, max_length=120)
    driver_filter: Literal["ANY", "RAIN", "HEAT", "AQI", "EVENT"] | None = None
    target_sku_theme: str | None = Field(default=None, min_length=2, max_length=48)
    execution_mode: Literal["SHADOW", "APPROVAL_REQUIRED", "AUTONOMOUS"] | None = None
    approval_ttl_minutes: int | None = Field(default=None, ge=5, le=60)
    trigger_threshold: float | None = Field(default=None, ge=40.0, le=99.0)
    reset_threshold: float | None = Field(default=None, ge=10.0, le=89.0)
    cooldown_minutes: int | None = Field(default=None, ge=15, le=1440)
    max_multiplier: float | None = Field(default=None, ge=1.05, le=2.5)
    priority: int | None = Field(default=None, ge=1, le=100)
    is_enabled: bool | None = None


class AdRuleOut(BaseModel):
    rule_id: UUID
    name: str
    city_id: str
    pin_code: str | None
    platform: str
    driver_filter: str
    target_sku_theme: str
    execution_mode: str
    approval_ttl_minutes: int
    trigger_threshold: float
    reset_threshold: float
    cooldown_minutes: int
    max_multiplier: float
    priority: int
    is_enabled: bool
    created_at_utc: datetime


def _rule_to_out(rule: AdRule) -> AdRuleOut:
    return AdRuleOut(
        rule_id=rule.rule_id,
        name=rule.name,
        city_id=rule.city_id,
        pin_code=rule.pin_code,
        platform=rule.platform,
        driver_filter=rule.driver_filter,
        target_sku_theme=rule.target_sku_theme,
        execution_mode=rule.execution_mode,
        approval_ttl_minutes=int(rule.approval_ttl_minutes),
        trigger_threshold=float(rule.trigger_threshold),
        reset_threshold=float(rule.reset_threshold),
        cooldown_minutes=int(rule.cooldown_minutes),
        max_multiplier=float(rule.max_multiplier),
        priority=int(rule.priority),
        is_enabled=bool(rule.is_enabled),
        created_at_utc=rule.created_at_utc,
    )


@router.get("")
async def list_rules(
    city_id: str | None = Query(default=None),
    enabled_only: bool = Query(default=False),
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, list[AdRuleOut]]:
    """List configured hysteresis rules ordered by priority."""
    stmt = select(AdRule).order_by(AdRule.priority.desc(), AdRule.created_at_utc.desc())
    if city_id and city_id.upper() != "ALL":
        stmt = stmt.where(AdRule.city_id.in_([city_id.upper(), "ALL"]))
    if enabled_only:
        stmt = stmt.where(AdRule.is_enabled.is_(True))
    rows = (await session.execute(stmt)).scalars().all()
    return {"rules": [_rule_to_out(r) for r in rows]}


@router.post("", status_code=status.HTTP_201_CREATED, dependencies=[Depends(require_api_write_key)])
async def create_rule(
    payload: AdRuleCreate,
    session: AsyncSession = Depends(get_db_session),
) -> AdRuleOut:
    """Create a new hysteresis ad-trigger rule enforcing a >= 10-point deadband."""
    rule = AdRule(
        name=payload.name,
        city_id=payload.city_id,
        pin_code=payload.pin_code,
        platform=payload.platform.value,
        driver_filter=payload.driver_filter,
        target_sku_theme=payload.target_sku_theme,
        execution_mode=payload.execution_mode.value,
        approval_ttl_minutes=payload.approval_ttl_minutes,
        trigger_threshold=Decimal(f"{payload.trigger_threshold:.2f}"),
        reset_threshold=Decimal(f"{payload.reset_threshold:.2f}"),
        cooldown_minutes=payload.cooldown_minutes,
        max_multiplier=Decimal(f"{payload.max_multiplier:.2f}"),
        priority=payload.priority,
        is_enabled=payload.is_enabled,
    )
    session.add(rule)
    await session.commit()
    await session.refresh(rule)
    return _rule_to_out(rule)


@router.patch("/{rule_id}", dependencies=[Depends(require_api_write_key)])
async def update_rule(
    rule_id: UUID,
    payload: AdRuleUpdate,
    session: AsyncSession = Depends(get_db_session),
) -> AdRuleOut:
    """Update thresholds/mode or enable/disable a rule (`409` if disabling an active rule)."""
    rule = await session.get(AdRule, rule_id)
    if rule is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Rule not found.")

    if payload.is_enabled is False and rule.is_enabled:
        active_count = await session.scalar(
            select(func.count())
            .select_from(PinCodeState)
            .where(PinCodeState.active_rule_id == rule_id)
        )
        if active_count and active_count > 0:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Cannot disable a rule that is currently active on a boosted pin code.",
            )

    new_trigger = (
        payload.trigger_threshold
        if payload.trigger_threshold is not None
        else float(rule.trigger_threshold)
    )
    new_reset = (
        payload.reset_threshold
        if payload.reset_threshold is not None
        else float(rule.reset_threshold)
    )
    if new_reset > new_trigger - 10.0:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="reset_threshold must be <= trigger_threshold - 10.0",
        )

    for field_name, value in payload.model_dump(exclude_unset=True).items():
        if field_name in ("trigger_threshold", "reset_threshold", "max_multiplier"):
            setattr(rule, field_name, Decimal(f"{float(value):.2f}"))
        else:
            setattr(rule, field_name, value)

    await session.commit()
    await session.refresh(rule)
    return _rule_to_out(rule)


@router.delete(
    "/{rule_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    dependencies=[Depends(require_api_write_key), Depends(require_not_readonly_demo)],
)
async def delete_rule(
    rule_id: UUID,
    session: AsyncSession = Depends(get_db_session),
) -> None:
    """Delete a rule unless it is currently active on a boosted pin or has PENDING approvals."""
    rule = await session.get(AdRule, rule_id)
    if rule is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Rule not found.")

    active_count = await session.scalar(
        select(func.count())
        .select_from(PinCodeState)
        .where(PinCodeState.active_rule_id == rule_id)
    )
    if active_count and active_count > 0:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Cannot delete rule while it is active on a boosted pin code.",
        )

    pending_count = await session.scalar(
        select(func.count())
        .select_from(PendingBoostApproval)
        .where(
            PendingBoostApproval.rule_id == rule_id,
            PendingBoostApproval.status == "PENDING",
        )
    )
    if pending_count and pending_count > 0:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Cannot delete rule while PENDING boost approvals reference it.",
        )

    await session.delete(rule)
    await session.commit()


@router.post("/evaluate", dependencies=[Depends(require_api_write_key)])
@limiter.limit("10/minute")
async def evaluate_rules_from_ui(
    request: Request,
    settings: EngineSettings = Depends(get_settings),
) -> dict[str, Any]:
    """UI-safe trigger for immediate hysteresis rule evaluation pass."""
    embedded_app = getattr(request.app.state, "embedded_sandbox_app", None)
    dispatcher = WebhookDispatcher(settings, embedded_sandbox_app=embedded_app)
    return await evaluate_all_pins(
        get_session_factory(),
        settings=settings,
        analytics_repo=AnalyticsRepository(settings),
        dispatcher=dispatcher,
    )
