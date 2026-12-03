"""Hysteresis state machine, Supply Circuit Breaker, Driver/SKU routing & Graduated Autonomy."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from engine.config import EngineSettings
from engine.db.analytics_repo import AnalyticsRepository
from engine.db.models import (
    AdRule,
    DailySpendLedger,
    GeoHoldoutAssignment,
    PendingBoostApproval,
    PinCodeState,
    WebhookAuditLog,
)
from engine.metrics import BOOST_TRANSITIONS_TOTAL
from engine.services.adapters import (
    AdPlatformAdapter,
    compute_idempotency_key,
    expand_platforms,
)
from engine.services.dispatcher import (
    WebhookDispatcher,
    send_approval_notification,
)
from shared import load_pincodes_by_code

logger = logging.getLogger("geosurge.engine.hysteresis")
IST_ZONE = ZoneInfo("Asia/Kolkata")


def _as_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _utc_hour_floor(dt: datetime) -> datetime:
    return _as_utc(dt).replace(minute=0, second=0, microsecond=0)  # type: ignore[union-attr]


@dataclass(frozen=True)
class SupplyStatus:
    """Evaluated dark-store capacity and rider ETA status for one pin code."""

    oms_fresh: bool
    derived_utilization_pct: float
    effective_utilization_pct: float
    effective_rider_eta_min: int
    effective_unserviceable: bool
    is_constrained: bool


def evaluate_supply_status(
    *,
    assignment: GeoHoldoutAssignment,
    state: PinCodeState,
    hot_orders_15m: int,
    now_utc: datetime,
    telemetry_ttl_minutes: int,
) -> SupplyStatus:
    """Compute effective utilization & ETA, ignoring stale OMS telemetry (> TTL)."""
    cap_ts = _as_utc(state.capacity_updated_at_utc)
    oms_fresh = cap_ts is not None and (now_utc - cap_ts) <= timedelta(minutes=telemetry_ttl_minutes)

    capacity_hr = max(1, int(assignment.dark_store_capacity_hr))
    derived_util = (float(hot_orders_15m) * 4.0 / float(capacity_hr)) * 100.0
    oms_util = float(state.live_capacity_utilization_pct) if oms_fresh else 0.0
    effective_util = max(oms_util, derived_util)
    effective_eta = int(state.live_rider_eta_min) if oms_fresh else 15
    effective_unserviceable = bool(state.is_store_unserviceable) if oms_fresh else False

    is_constrained = (
        effective_unserviceable
        or effective_util >= float(assignment.max_capacity_utilization_pct)
        or effective_eta > int(assignment.max_rider_eta_min)
    )
    return SupplyStatus(
        oms_fresh=oms_fresh,
        derived_utilization_pct=round(derived_util, 2),
        effective_utilization_pct=round(effective_util, 2),
        effective_rider_eta_min=effective_eta,
        effective_unserviceable=effective_unserviceable,
        is_constrained=is_constrained,
    )


def select_matching_rule(
    rules: list[AdRule],
    *,
    pin_code: str,
    city_id: str,
    primary_driver_category: str,
) -> AdRule | None:
    """Select highest-priority enabled rule matching pin/city and weather/event driver."""
    candidates: list[tuple[tuple[int, int, int, datetime], AdRule]] = []
    driver_upper = (primary_driver_category or "NONE").upper()

    for rule in rules:
        if not rule.is_enabled:
            continue
        if rule.pin_code is not None:
            if rule.pin_code != pin_code:
                continue
            pin_spec = 2
        elif rule.city_id == city_id:
            pin_spec = 1
        elif rule.city_id == "ALL":
            pin_spec = 0
        else:
            continue

        rule_driver = (rule.driver_filter or "ANY").upper()
        if rule_driver == driver_upper and driver_upper != "NONE":
            driver_spec = 1
        elif rule_driver == "ANY":
            driver_spec = 0
        else:
            continue

        created = _as_utc(rule.created_at_utc) or datetime.fromtimestamp(0, tz=timezone.utc)
        candidates.append(((pin_spec, driver_spec, int(rule.priority), created), rule))

    if not candidates:
        return None
    candidates.sort(key=lambda item: item[0], reverse=True)
    return candidates[0][1]


def compute_hourly_incremental_cost(
    *,
    daily_base_budget_inr: float,
    multiplier: float,
    platform_setting: str,
) -> float:
    """Doc 4 Section 4.4 Eq: `(daily_base_budget_inr / 24) * (mult - 1.0) * platform_count`."""
    platform_count = len(expand_platforms(platform_setting))
    return round((float(daily_base_budget_inr) / 24.0) * max(0.0, float(multiplier) - 1.0) * platform_count, 2)


async def _find_spare_spillover_pins(
    session: AsyncSession,
    *,
    assignment: GeoHoldoutAssignment,
    hot_orders_by_pin: dict[str, int],
    now_utc: datetime,
    telemetry_ttl_minutes: int,
) -> list[str]:
    """Return adjacent TREATMENT-only spillover pins with < 70% utilization (never CONTROL)."""
    recommended: list[str] = []
    for candidate_pin in assignment.spillover_pin_codes or []:
        cand_assign = await session.get(GeoHoldoutAssignment, candidate_pin)
        cand_state = await session.get(PinCodeState, candidate_pin)
        if cand_assign is None or cand_state is None:
            continue
        if cand_assign.cohort != "TREATMENT":
            continue
        status = evaluate_supply_status(
            assignment=cand_assign,
            state=cand_state,
            hot_orders_15m=hot_orders_by_pin.get(candidate_pin, 0),
            now_utc=now_utc,
            telemetry_ttl_minutes=telemetry_ttl_minutes,
        )
        if not status.effective_unserviceable and status.effective_utilization_pct < 70.0:
            recommended.append(candidate_pin)
    return recommended


async def _get_or_create_spend_ledger(
    session: AsyncSession, *, spend_date_ist: Any, pin_code: str
) -> DailySpendLedger:
    ledger = await session.get(DailySpendLedger, (spend_date_ist, pin_code))
    if ledger is None:
        ledger = DailySpendLedger(
            spend_date_ist=spend_date_ist,
            pin_code=pin_code,
            committed_spend_inr=Decimal("0.00"),
            boost_activations=0,
        )
        session.add(ledger)
        await session.flush()
    return ledger


def _build_suppression_audit_row(
    *,
    pin_code: str,
    city_id: str,
    cohort: str,
    rule_id: UUID | None,
    platform: str,
    sku_theme: str,
    action: str,
    spike_score: float,
    applied_multiplier: float,
    request_payload: dict[str, Any],
    response_body: dict[str, Any] | None = None,
) -> WebhookAuditLog:
    return WebhookAuditLog(
        log_id=uuid4(),
        idempotency_key=uuid4(),
        pin_code=pin_code,
        city_id=city_id,
        cohort=cohort,
        rule_id=rule_id,
        platform=platform,
        sku_theme=sku_theme,
        action=action,
        spike_score=Decimal(f"{spike_score:.2f}"),
        applied_multiplier=Decimal(f"{applied_multiplier:.2f}"),
        request_payload=request_payload,
        delivery_status="SUPPRESSED",
        response_body=response_body,
        attempt_count=0,
    )


def _create_outbound_audit_logs(
    *,
    session: AsyncSession,
    adapter: AdPlatformAdapter,
    rule_id: UUID | None,
    pin_code: str,
    city_id: str,
    cohort: str,
    platform_setting: str,
    sku_theme: str,
    action: str,
    multiplier: float,
    daily_base_budget_inr: float,
    spike_score: float,
    primary_driver: str,
    state_seq: int,
    now_utc: datetime,
) -> list[UUID]:
    """Persist `PENDING` outbound webhook audit logs with 60s outbox lease."""
    hour_bucket = _utc_hour_floor(now_utc).strftime("%Y%m%d%H")
    lease_until = now_utc + timedelta(seconds=60)
    created_ids: list[UUID] = []

    for plat in expand_platforms(platform_setting):
        idem_key = compute_idempotency_key(
            rule_id=rule_id,
            pin_code=pin_code,
            hour_bucket_utc=hour_bucket,
            action=action,
            platform=plat,
            state_seq=state_seq,
        )
        prepared = adapter.build_request(
            platform=plat,
            pin_code=pin_code,
            action=action,
            sku_theme=sku_theme,
            multiplier=multiplier,
            daily_base_budget_inr=daily_base_budget_inr,
            spike_score=spike_score,
            primary_driver=primary_driver,
            idempotency_key=idem_key,
        )
        log_id = uuid4()
        session.add(
            WebhookAuditLog(
                log_id=log_id,
                idempotency_key=idem_key,
                pin_code=pin_code,
                city_id=city_id,
                cohort=cohort,
                rule_id=rule_id,
                platform=plat,
                sku_theme=sku_theme,
                action=action,
                spike_score=Decimal(f"{spike_score:.2f}"),
                applied_multiplier=Decimal(
                    "1.00" if action == "BOOST_RESET" else f"{multiplier:.2f}"
                ),
                request_payload=prepared.payload,
                delivery_status="PENDING",
                lease_until_utc=lease_until,
                attempt_count=0,
            )
        )
        created_ids.append(log_id)
    return created_ids


async def evaluate_all_pins(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    settings: EngineSettings,
    analytics_repo: AnalyticsRepository,
    dispatcher: WebhookDispatcher,
    score_overrides: dict[str, dict[str, Any]] | None = None,
    now_utc: datetime | None = None,
    dispatch_async: bool = True,
) -> dict[str, Any]:
    """Evaluate all 30 pins against active hysteresis rules inside per-pin row locks."""
    now = _as_utc(now_utc) or datetime.now(timezone.utc)
    hour_floor = _utc_hour_floor(now)
    spend_date_ist = now.astimezone(IST_ZONE).date()
    adapter = AdPlatformAdapter(settings)
    pincodes_meta = load_pincodes_by_code()

    async with session_factory() as read_sess:
        score_rows = await analytics_repo.fetch_latest_demand_scores(read_sess, city_id="ALL")
        hot_orders_map = await analytics_repo.fetch_hot_orders_15m(read_sess)
        all_rules = list((await read_sess.execute(select(AdRule))).scalars().all())
        all_assignments = list(
            (await read_sess.execute(select(GeoHoldoutAssignment))).scalars().all()
        )

    score_by_pin: dict[str, dict[str, Any]] = {str(r["pin_code"]): r for r in score_rows}
    if score_overrides:
        score_by_pin.update(score_overrides)

    rules_by_id: dict[UUID, AdRule] = {r.rule_id: r for r in all_rules}
    summary = {
        "evaluated_pins": 0,
        "boosts_started": 0,
        "boosts_reset": 0,
        "approvals_queued": 0,
        "shadow_simulated": 0,
        "suppressed_control": 0,
        "suppressed_budget": 0,
        "suppressed_supply": 0,
    }
    outbound_log_ids: list[UUID] = []
    pending_notifications: list[PendingBoostApproval] = []
    spend_records_to_sync: list[dict[str, Any]] = []

    for assignment in all_assignments:
        pin = assignment.pin_code
        summary["evaluated_pins"] += 1
        meta = pincodes_meta.get(pin, {})
        score_row = score_by_pin.get(pin, {})
        spike_score = float(score_row.get("spike_score", 0.0))
        rec_mult = float(score_row.get("recommended_multiplier", 1.0))
        primary_driver = str(score_row.get("primary_driver", "Normal Baseline"))
        primary_driver_cat = str(score_row.get("primary_driver_category", "NONE")).upper()
        hot_15m = int(hot_orders_map.get(pin, 0))

        async with session_factory() as session:
            state_stmt = (
                select(PinCodeState)
                .where(PinCodeState.pin_code == pin)
                .with_for_update()
            )
            state = (await session.execute(state_stmt)).scalar_one_or_none()
            if state is None:
                continue

            state.last_spike_score = Decimal(f"{spike_score:.2f}")
            state.updated_at_utc = now

            supply = evaluate_supply_status(
                assignment=assignment,
                state=state,
                hot_orders_15m=hot_15m,
                now_utc=now,
                telemetry_ttl_minutes=settings.supply_telemetry_ttl_minutes,
            )

            # Transition COOLDOWN -> IDLE if cooldown expired
            cooldown_until = _as_utc(state.cooldown_until_utc)
            if state.current_state == "COOLDOWN":
                if cooldown_until is None or now >= cooldown_until:
                    state.current_state = "IDLE"
                    state.cooldown_until_utc = None
                else:
                    await session.commit()
                    continue

            # Evaluate BOOST_ACTIVE strictly against active_rule_id
            if state.current_state == "BOOST_ACTIVE":
                active_rule = rules_by_id.get(state.active_rule_id) if state.active_rule_id else None
                reset_threshold = float(active_rule.reset_threshold) if active_rule else 60.0
                cooldown_minutes = int(active_rule.cooldown_minutes) if active_rule else 120
                platform_setting = active_rule.platform if active_rule else "BOTH"
                reset_sku_theme = state.active_sku_theme or (
                    active_rule.target_sku_theme if active_rule else "GENERAL_SURGE"
                )

                reset_reason: str | None = None
                if supply.is_constrained:
                    reset_reason = "SUPPRESSED_SUPPLY_CONSTRAINED"
                    spillovers = await _find_spare_spillover_pins(
                        session,
                        assignment=assignment,
                        hot_orders_by_pin=hot_orders_map,
                        now_utc=now,
                        telemetry_ttl_minutes=settings.supply_telemetry_ttl_minutes,
                    )
                    session.add(
                        _build_suppression_audit_row(
                            pin_code=pin,
                            city_id=assignment.city_id,
                            cohort=assignment.cohort,
                            rule_id=state.active_rule_id,
                            platform=platform_setting,
                            sku_theme=reset_sku_theme,
                            action="SUPPRESSED_SUPPLY_CONSTRAINED",
                            spike_score=spike_score,
                            applied_multiplier=1.0,
                            request_payload={
                                "pin_code": pin,
                                "effective_utilization_pct": supply.effective_utilization_pct,
                                "effective_rider_eta_min": supply.effective_rider_eta_min,
                                "effective_unserviceable": supply.effective_unserviceable,
                            },
                            response_body={"recommended_spillover_pins": spillovers},
                        )
                    )
                    summary["suppressed_supply"] += 1
                    BOOST_TRANSITIONS_TOTAL.labels(
                        action="SUPPRESSED_SUPPLY_CONSTRAINED", city_id=assignment.city_id
                    ).inc()

                elif spike_score < reset_threshold:
                    reset_reason = "THRESHOLD_RESET"

                else:
                    # Check hourly incremental spend accrual
                    last_billed = _as_utc(state.last_billed_hour_utc)
                    if last_billed is None or hour_floor > last_billed:
                        ledger = await _get_or_create_spend_ledger(
                            session, spend_date_ist=spend_date_ist, pin_code=pin
                        )
                        delta_cost = compute_hourly_incremental_cost(
                            daily_base_budget_inr=float(assignment.daily_base_budget_inr),
                            multiplier=float(state.active_multiplier),
                            platform_setting=platform_setting,
                        )
                        if float(ledger.committed_spend_inr) + delta_cost > float(
                            assignment.daily_cap_inr
                        ):
                            reset_reason = "SUPPRESSED_BUDGET_CAP"
                            session.add(
                                _build_suppression_audit_row(
                                    pin_code=pin,
                                    city_id=assignment.city_id,
                                    cohort=assignment.cohort,
                                    rule_id=state.active_rule_id,
                                    platform=platform_setting,
                                    sku_theme=reset_sku_theme,
                                    action="SUPPRESSED_BUDGET_CAP",
                                    spike_score=spike_score,
                                    applied_multiplier=1.0,
                                    request_payload={
                                        "pin_code": pin,
                                        "committed_spend_inr": float(ledger.committed_spend_inr),
                                        "delta_cost_inr": delta_cost,
                                        "daily_cap_inr": float(assignment.daily_cap_inr),
                                    },
                                )
                            )
                            summary["suppressed_budget"] += 1
                            BOOST_TRANSITIONS_TOTAL.labels(
                                action="SUPPRESSED_BUDGET_CAP", city_id=assignment.city_id
                            ).inc()
                        else:
                            ledger.committed_spend_inr = Decimal(
                                f"{float(ledger.committed_spend_inr) + delta_cost:.2f}"
                            )
                            ledger.updated_at_utc = now
                            state.last_billed_hour_utc = hour_floor
                            spend_records_to_sync.append(
                                {
                                    "city_id": assignment.city_id,
                                    "pin_code": pin,
                                    "cohort": assignment.cohort,
                                    "hour_utc": hour_floor,
                                    "ad_spend_inr": delta_cost,
                                    "active_multiplier": float(state.active_multiplier),
                                }
                            )

                if reset_reason is not None:
                    state.state_seq += 1
                    created_ids = _create_outbound_audit_logs(
                        session=session,
                        adapter=adapter,
                        rule_id=state.active_rule_id,
                        pin_code=pin,
                        city_id=assignment.city_id,
                        cohort=assignment.cohort,
                        platform_setting=platform_setting,
                        sku_theme=reset_sku_theme,
                        action="BOOST_RESET",
                        multiplier=1.0,
                        daily_base_budget_inr=float(assignment.daily_base_budget_inr),
                        spike_score=spike_score,
                        primary_driver=primary_driver,
                        state_seq=state.state_seq,
                        now_utc=now,
                    )
                    outbound_log_ids.extend(created_ids)
                    state.current_state = "COOLDOWN"
                    state.active_rule_id = None
                    state.active_multiplier = Decimal("1.00")
                    state.active_sku_theme = None
                    state.state_entered_at_utc = now
                    state.cooldown_until_utc = now + timedelta(minutes=cooldown_minutes)
                    summary["boosts_reset"] += 1
                    BOOST_TRANSITIONS_TOTAL.labels(
                        action="BOOST_RESET", city_id=assignment.city_id
                    ).inc()

                await session.commit()
                continue

            # IDLE state evaluation
            matched_rule = select_matching_rule(
                all_rules,
                pin_code=pin,
                city_id=assignment.city_id,
                primary_driver_category=primary_driver_cat,
            )
            if matched_rule is None:
                await session.commit()
                continue

            # Clear expired or subsided approval suppression
            suppressed_until = _as_utc(state.approval_suppressed_until_utc)
            if suppressed_until is not None and (
                now >= suppressed_until or spike_score < float(matched_rule.reset_threshold)
            ):
                state.approval_suppressed_until_utc = None
                state.approval_suppressed_rule_id = None

            if spike_score < float(matched_rule.trigger_threshold):
                await session.commit()
                continue

            # Guardrail #8: Hard Control-Group Isolation
            if assignment.cohort == "CONTROL":
                session.add(
                    _build_suppression_audit_row(
                        pin_code=pin,
                        city_id=assignment.city_id,
                        cohort="CONTROL",
                        rule_id=matched_rule.rule_id,
                        platform=matched_rule.platform,
                        sku_theme=matched_rule.target_sku_theme,
                        action="SUPPRESSED_CONTROL",
                        spike_score=spike_score,
                        applied_multiplier=1.0,
                        request_payload={
                            "pin_code": pin,
                            "cohort": "CONTROL",
                            "spike_score": spike_score,
                            "trigger_threshold": float(matched_rule.trigger_threshold),
                        },
                    )
                )
                summary["suppressed_control"] += 1
                BOOST_TRANSITIONS_TOTAL.labels(
                    action="SUPPRESSED_CONTROL", city_id=assignment.city_id
                ).inc()
                await session.commit()
                continue

            # Supply Circuit Breaker
            if supply.is_constrained:
                spillovers = await _find_spare_spillover_pins(
                    session,
                    assignment=assignment,
                    hot_orders_by_pin=hot_orders_map,
                    now_utc=now,
                    telemetry_ttl_minutes=settings.supply_telemetry_ttl_minutes,
                )
                session.add(
                    _build_suppression_audit_row(
                        pin_code=pin,
                        city_id=assignment.city_id,
                        cohort=assignment.cohort,
                        rule_id=matched_rule.rule_id,
                        platform=matched_rule.platform,
                        sku_theme=matched_rule.target_sku_theme,
                        action="SUPPRESSED_SUPPLY_CONSTRAINED",
                        spike_score=spike_score,
                        applied_multiplier=1.0,
                        request_payload={
                            "pin_code": pin,
                            "effective_utilization_pct": supply.effective_utilization_pct,
                            "effective_rider_eta_min": supply.effective_rider_eta_min,
                            "effective_unserviceable": supply.effective_unserviceable,
                        },
                        response_body={"recommended_spillover_pins": spillovers},
                    )
                )
                summary["suppressed_supply"] += 1
                BOOST_TRANSITIONS_TOTAL.labels(
                    action="SUPPRESSED_SUPPLY_CONSTRAINED", city_id=assignment.city_id
                ).inc()
                await session.commit()
                continue

            target_mult = round(
                min(max(1.05, rec_mult), float(matched_rule.max_multiplier)), 2
            )
            delta_cost = compute_hourly_incremental_cost(
                daily_base_budget_inr=float(assignment.daily_base_budget_inr),
                multiplier=target_mult,
                platform_setting=matched_rule.platform,
            )
            ledger = await _get_or_create_spend_ledger(
                session, spend_date_ist=spend_date_ist, pin_code=pin
            )
            if float(ledger.committed_spend_inr) + delta_cost > float(assignment.daily_cap_inr):
                session.add(
                    _build_suppression_audit_row(
                        pin_code=pin,
                        city_id=assignment.city_id,
                        cohort=assignment.cohort,
                        rule_id=matched_rule.rule_id,
                        platform=matched_rule.platform,
                        sku_theme=matched_rule.target_sku_theme,
                        action="SUPPRESSED_BUDGET_CAP",
                        spike_score=spike_score,
                        applied_multiplier=1.0,
                        request_payload={
                            "pin_code": pin,
                            "committed_spend_inr": float(ledger.committed_spend_inr),
                            "delta_cost_inr": delta_cost,
                            "daily_cap_inr": float(assignment.daily_cap_inr),
                        },
                    )
                )
                summary["suppressed_budget"] += 1
                BOOST_TRANSITIONS_TOTAL.labels(
                    action="SUPPRESSED_BUDGET_CAP", city_id=assignment.city_id
                ).inc()
                await session.commit()
                continue

            exec_mode = matched_rule.execution_mode.upper()
            if exec_mode == "SHADOW":
                sim_payload = adapter.build_request(
                    platform=expand_platforms(matched_rule.platform)[0],
                    pin_code=pin,
                    action="BOOST_START",
                    sku_theme=matched_rule.target_sku_theme,
                    multiplier=target_mult,
                    daily_base_budget_inr=float(assignment.daily_base_budget_inr),
                    spike_score=spike_score,
                    primary_driver=primary_driver,
                    idempotency_key=uuid4(),
                ).payload
                session.add(
                    _build_suppression_audit_row(
                        pin_code=pin,
                        city_id=assignment.city_id,
                        cohort=assignment.cohort,
                        rule_id=matched_rule.rule_id,
                        platform=matched_rule.platform,
                        sku_theme=matched_rule.target_sku_theme,
                        action="SHADOW_SIMULATED",
                        spike_score=spike_score,
                        applied_multiplier=target_mult,
                        request_payload={
                            "simulated_payload": sim_payload,
                            "projected_hourly_spend_inr": delta_cost,
                        },
                    )
                )
                summary["shadow_simulated"] += 1
                BOOST_TRANSITIONS_TOTAL.labels(
                    action="SHADOW_SIMULATED", city_id=assignment.city_id
                ).inc()
                await session.commit()
                continue

            if exec_mode == "APPROVAL_REQUIRED":
                suppressed_until = _as_utc(state.approval_suppressed_until_utc)
                if (
                    state.approval_suppressed_rule_id == matched_rule.rule_id
                    and suppressed_until is not None
                    and now < suppressed_until
                ):
                    await session.commit()
                    continue

                existing_pending = (
                    await session.execute(
                        select(PendingBoostApproval).where(
                            PendingBoostApproval.pin_code == pin,
                            PendingBoostApproval.rule_id == matched_rule.rule_id,
                            PendingBoostApproval.status == "PENDING",
                            PendingBoostApproval.expires_at_utc > now,
                        )
                    )
                ).scalar_one_or_none()
                if existing_pending is None:
                    approval = PendingBoostApproval(
                        approval_id=uuid4(),
                        pin_code=pin,
                        city_id=assignment.city_id,
                        rule_id=matched_rule.rule_id,
                        platform=matched_rule.platform,
                        sku_theme=matched_rule.target_sku_theme,
                        proposed_multiplier=Decimal(f"{target_mult:.2f}"),
                        spike_score=Decimal(f"{spike_score:.2f}"),
                        primary_driver=primary_driver[:120],
                        projected_hourly_spend_inr=Decimal(f"{delta_cost:.2f}"),
                        status="PENDING",
                        expires_at_utc=now + timedelta(minutes=int(matched_rule.approval_ttl_minutes)),
                    )
                    session.add(approval)
                    session.add(
                        _build_suppression_audit_row(
                            pin_code=pin,
                            city_id=assignment.city_id,
                            cohort=assignment.cohort,
                            rule_id=matched_rule.rule_id,
                            platform=matched_rule.platform,
                            sku_theme=matched_rule.target_sku_theme,
                            action="APPROVAL_PENDING",
                            spike_score=spike_score,
                            applied_multiplier=target_mult,
                            request_payload={
                                "approval_id": str(approval.approval_id),
                                "pin_code": pin,
                                "proposed_multiplier": target_mult,
                                "projected_hourly_spend_inr": delta_cost,
                                "zone_name": meta.get("zone_name", assignment.zone_name),
                            },
                        )
                    )
                    summary["approvals_queued"] += 1
                    BOOST_TRANSITIONS_TOTAL.labels(
                        action="APPROVAL_PENDING", city_id=assignment.city_id
                    ).inc()
                    pending_notifications.append(approval)
                await session.commit()
                continue

            # AUTONOMOUS execution: IDLE -> BOOST_ACTIVE
            state.state_seq += 1
            state.current_state = "BOOST_ACTIVE"
            state.active_rule_id = matched_rule.rule_id
            state.active_multiplier = Decimal(f"{target_mult:.2f}")
            state.active_sku_theme = matched_rule.target_sku_theme
            state.state_entered_at_utc = now
            state.last_billed_hour_utc = hour_floor
            state.cooldown_until_utc = None

            ledger.committed_spend_inr = Decimal(
                f"{float(ledger.committed_spend_inr) + delta_cost:.2f}"
            )
            ledger.boost_activations += 1
            ledger.updated_at_utc = now

            created_ids = _create_outbound_audit_logs(
                session=session,
                adapter=adapter,
                rule_id=matched_rule.rule_id,
                pin_code=pin,
                city_id=assignment.city_id,
                cohort=assignment.cohort,
                platform_setting=matched_rule.platform,
                sku_theme=matched_rule.target_sku_theme,
                action="BOOST_START",
                multiplier=target_mult,
                daily_base_budget_inr=float(assignment.daily_base_budget_inr),
                spike_score=spike_score,
                primary_driver=primary_driver,
                state_seq=state.state_seq,
                now_utc=now,
            )
            outbound_log_ids.extend(created_ids)
            spend_records_to_sync.append(
                {
                    "city_id": assignment.city_id,
                    "pin_code": pin,
                    "cohort": assignment.cohort,
                    "hour_utc": hour_floor,
                    "ad_spend_inr": delta_cost,
                    "active_multiplier": target_mult,
                }
            )
            summary["boosts_started"] += 1
            BOOST_TRANSITIONS_TOTAL.labels(
                action="BOOST_START", city_id=assignment.city_id
            ).inc()
            await session.commit()

    # Sync hourly ad spend outside row locks
    if spend_records_to_sync:
        async with session_factory() as spend_sess:
            for item in spend_records_to_sync:
                await analytics_repo.record_hourly_ad_spend(spend_sess, **item)
            await spend_sess.commit()

    if dispatch_async and outbound_log_ids:
        await dispatcher.dispatch_many(session_factory, outbound_log_ids)

    for approval in pending_notifications:
        await send_approval_notification(settings, approval)

    return summary


async def process_approval_decision(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    approval_id: UUID,
    decision: str,
    decided_by: str,
    settings: EngineSettings,
    analytics_repo: AnalyticsRepository,
    dispatcher: WebhookDispatcher,
    now_utc: datetime | None = None,
    dispatch_async: bool = True,
) -> tuple[PendingBoostApproval, int]:
    """Lock `pending_boost_approvals` + `pin_code_state FOR UPDATE` and execute APPROVE/REJECT."""
    now = _as_utc(now_utc) or datetime.now(timezone.utc)
    hour_floor = _utc_hour_floor(now)
    spend_date_ist = now.astimezone(IST_ZONE).date()
    adapter = AdPlatformAdapter(settings)

    async with session_factory() as read_sess:
        hot_orders_map = await analytics_repo.fetch_hot_orders_15m(read_sess)

    outbound_log_ids: list[UUID] = []
    spend_item: dict[str, Any] | None = None

    async with session_factory() as session:
        approval = (
            await session.execute(
                select(PendingBoostApproval)
                .where(PendingBoostApproval.approval_id == approval_id)
                .with_for_update()
            )
        ).scalar_one_or_none()
        if approval is None:
            raise LookupError(f"Approval {approval_id} not found")

        state = (
            await session.execute(
                select(PinCodeState)
                .where(PinCodeState.pin_code == approval.pin_code)
                .with_for_update()
            )
        ).scalar_one_or_none()
        assignment = await session.get(GeoHoldoutAssignment, approval.pin_code)
        rule = await session.get(AdRule, approval.rule_id) if approval.rule_id else None

        if approval.status != "PENDING":
            raise RuntimeError(f"Approval {approval_id} is already {approval.status}")

        expires_at = _as_utc(approval.expires_at_utc)
        if expires_at is not None and now >= expires_at:
            approval.status = "EXPIRED"
            approval.decided_by = decided_by
            approval.decided_at_utc = now
            cooldown_mins = int(rule.cooldown_minutes) if rule else 120
            if state is not None:
                state.approval_suppressed_rule_id = approval.rule_id
                state.approval_suppressed_until_utc = now + timedelta(minutes=cooldown_mins)
                state.updated_at_utc = now
            await session.commit()
            return approval, 410

        if state is None or assignment is None:
            raise LookupError(f"Pin state missing for {approval.pin_code}")

        if decision.upper() == "REJECT":
            approval.status = "REJECTED"
            approval.decided_by = decided_by
            approval.decided_at_utc = now
            cooldown_mins = int(rule.cooldown_minutes) if rule else 120
            state.approval_suppressed_rule_id = approval.rule_id
            state.approval_suppressed_until_utc = now + timedelta(minutes=cooldown_mins)
            state.updated_at_utc = now
            await session.commit()
            return approval, 200

        # APPROVE: verify IDLE state, cohort, supply, and daily spend cap
        if state.current_state != "IDLE":
            raise RuntimeError(
                f"Cannot approve boost for pin {approval.pin_code} while state is {state.current_state}"
            )
        if assignment.cohort == "CONTROL":
            raise PermissionError("CONTROL cohort pins cannot be approved for ad boosts.")

        supply = evaluate_supply_status(
            assignment=assignment,
            state=state,
            hot_orders_15m=hot_orders_map.get(approval.pin_code, 0),
            now_utc=now,
            telemetry_ttl_minutes=settings.supply_telemetry_ttl_minutes,
        )
        if supply.is_constrained:
            raise ValueError("Cannot approve boost: dark store is currently supply constrained.")

        target_mult = float(approval.proposed_multiplier)
        delta_cost = compute_hourly_incremental_cost(
            daily_base_budget_inr=float(assignment.daily_base_budget_inr),
            multiplier=target_mult,
            platform_setting=approval.platform,
        )
        ledger = await _get_or_create_spend_ledger(
            session, spend_date_ist=spend_date_ist, pin_code=approval.pin_code
        )
        if float(ledger.committed_spend_inr) + delta_cost > float(assignment.daily_cap_inr):
            raise ValueError("Cannot approve boost: daily IST spend cap would be exceeded.")

        approval.status = "APPROVED"
        approval.decided_by = decided_by
        approval.decided_at_utc = now

        state.state_seq += 1
        state.current_state = "BOOST_ACTIVE"
        state.active_rule_id = approval.rule_id
        state.active_multiplier = approval.proposed_multiplier
        state.active_sku_theme = approval.sku_theme
        state.state_entered_at_utc = now
        state.last_billed_hour_utc = hour_floor
        state.cooldown_until_utc = None
        state.approval_suppressed_rule_id = None
        state.approval_suppressed_until_utc = None
        state.updated_at_utc = now

        ledger.committed_spend_inr = Decimal(
            f"{float(ledger.committed_spend_inr) + delta_cost:.2f}"
        )
        ledger.boost_activations += 1
        ledger.updated_at_utc = now

        outbound_log_ids = _create_outbound_audit_logs(
            session=session,
            adapter=adapter,
            rule_id=approval.rule_id,
            pin_code=approval.pin_code,
            city_id=assignment.city_id,
            cohort=assignment.cohort,
            platform_setting=approval.platform,
            sku_theme=approval.sku_theme,
            action="BOOST_START",
            multiplier=target_mult,
            daily_base_budget_inr=float(assignment.daily_base_budget_inr),
            spike_score=float(approval.spike_score),
            primary_driver=approval.primary_driver,
            state_seq=state.state_seq,
            now_utc=now,
        )
        spend_item = {
            "city_id": assignment.city_id,
            "pin_code": approval.pin_code,
            "cohort": assignment.cohort,
            "hour_utc": hour_floor,
            "ad_spend_inr": delta_cost,
            "active_multiplier": target_mult,
        }
        BOOST_TRANSITIONS_TOTAL.labels(
            action="BOOST_START", city_id=assignment.city_id
        ).inc()
        await session.commit()

    if spend_item is not None:
        async with session_factory() as spend_sess:
            await analytics_repo.record_hourly_ad_spend(spend_sess, **spend_item)
            await spend_sess.commit()

    if dispatch_async and outbound_log_ids:
        await dispatcher.dispatch_many(session_factory, outbound_log_ids)

    return approval, 200
