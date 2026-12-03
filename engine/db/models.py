"""SQLAlchemy 2.0 ORM models matching `infra/postgres/01_init_oltp.sql` and `02_cloud_lite_olap.sql`."""

from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    JSON,
    Numeric,
    String,
    Text,
    Uuid,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


def utc_now() -> datetime:
    """Return timezone-aware UTC timestamp."""
    return datetime.now(timezone.utc)


JsonDictType = JSONB().with_variant(JSON(), "sqlite")
TextArrayType = ARRAY(String).with_variant(JSON(), "sqlite")


class Base(DeclarativeBase):
    """Declarative base for GeoSurge OLTP & Cloud-Lite OLAP tables."""


class GeoHoldoutAssignment(Base):
    __tablename__ = "geo_holdout_assignments"

    pin_code: Mapped[str] = mapped_column(String(10), primary_key=True)
    city_id: Mapped[str] = mapped_column(String(8), nullable=False)
    zone_name: Mapped[str] = mapped_column(String(80), nullable=False)
    cohort: Mapped[str] = mapped_column(String(16), nullable=False)
    daily_base_budget_inr: Mapped[Decimal] = mapped_column(
        Numeric(10, 2), nullable=False, default=Decimal("5000.00")
    )
    daily_cap_inr: Mapped[Decimal] = mapped_column(
        Numeric(10, 2), nullable=False, default=Decimal("2500.00")
    )
    dark_store_capacity_hr: Mapped[int] = mapped_column(Integer, nullable=False, default=380)
    max_capacity_utilization_pct: Mapped[Decimal] = mapped_column(
        Numeric(5, 2), nullable=False, default=Decimal("85.00")
    )
    max_rider_eta_min: Mapped[int] = mapped_column(Integer, nullable=False, default=35)
    spillover_pin_codes: Mapped[list[str]] = mapped_column(TextArrayType, nullable=False, default=list)
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now
    )


class AdRule(Base):
    __tablename__ = "ad_rules"
    __table_args__ = (
        CheckConstraint("reset_threshold <= trigger_threshold - 10", name="chk_hysteresis_gap"),
    )

    rule_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    name: Mapped[str] = mapped_column(String(120), nullable=False)
    city_id: Mapped[str] = mapped_column(String(8), nullable=False)
    pin_code: Mapped[str | None] = mapped_column(String(10), nullable=True)
    platform: Mapped[str] = mapped_column(String(16), nullable=False)
    driver_filter: Mapped[str] = mapped_column(String(16), nullable=False, default="ANY")
    target_sku_theme: Mapped[str] = mapped_column(String(48), nullable=False, default="GENERAL_SURGE")
    execution_mode: Mapped[str] = mapped_column(String(24), nullable=False, default="AUTONOMOUS")
    approval_ttl_minutes: Mapped[int] = mapped_column(Integer, nullable=False, default=15)
    trigger_threshold: Mapped[Decimal] = mapped_column(Numeric(5, 2), nullable=False)
    reset_threshold: Mapped[Decimal] = mapped_column(Numeric(5, 2), nullable=False)
    cooldown_minutes: Mapped[int] = mapped_column(Integer, nullable=False, default=120)
    max_multiplier: Mapped[Decimal] = mapped_column(
        Numeric(4, 2), nullable=False, default=Decimal("2.00")
    )
    priority: Mapped[int] = mapped_column(Integer, nullable=False, default=10)
    is_enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now
    )


class PinCodeState(Base):
    __tablename__ = "pin_code_state"

    pin_code: Mapped[str] = mapped_column(
        String(10), ForeignKey("geo_holdout_assignments.pin_code"), primary_key=True
    )
    current_state: Mapped[str] = mapped_column(String(20), nullable=False, default="IDLE")
    active_rule_id: Mapped[UUID | None] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("ad_rules.rule_id", ondelete="RESTRICT"), nullable=True
    )
    active_multiplier: Mapped[Decimal] = mapped_column(
        Numeric(4, 2), nullable=False, default=Decimal("1.00")
    )
    active_sku_theme: Mapped[str | None] = mapped_column(String(48), nullable=True)
    last_spike_score: Mapped[Decimal] = mapped_column(
        Numeric(5, 2), nullable=False, default=Decimal("0.00")
    )
    live_capacity_utilization_pct: Mapped[Decimal] = mapped_column(
        Numeric(5, 2), nullable=False, default=Decimal("0.00")
    )
    live_rider_eta_min: Mapped[int] = mapped_column(Integer, nullable=False, default=15)
    is_store_unserviceable: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    capacity_updated_at_utc: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    approval_suppressed_rule_id: Mapped[UUID | None] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("ad_rules.rule_id", ondelete="SET NULL"), nullable=True
    )
    approval_suppressed_until_utc: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    state_seq: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_billed_hour_utc: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    state_entered_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now
    )
    cooldown_until_utc: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now
    )


class DailySpendLedger(Base):
    __tablename__ = "daily_spend_ledger"

    spend_date_ist: Mapped[date] = mapped_column(Date, primary_key=True)
    pin_code: Mapped[str] = mapped_column(
        String(10), ForeignKey("geo_holdout_assignments.pin_code"), primary_key=True
    )
    committed_spend_inr: Mapped[Decimal] = mapped_column(
        Numeric(12, 2), nullable=False, default=Decimal("0.00")
    )
    boost_activations: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now
    )


class WebhookAuditLog(Base):
    __tablename__ = "webhook_audit_logs"
    __table_args__ = (
        Index(
            "uq_webhook_outbound_idempotency",
            "idempotency_key",
            unique=True,
            postgresql_where=text("action IN ('BOOST_START', 'BOOST_RESET')"),
            sqlite_where=text("action IN ('BOOST_START', 'BOOST_RESET')"),
        ),
        Index("idx_webhook_audit_created", "created_at_utc"),
    )

    log_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    idempotency_key: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    pin_code: Mapped[str] = mapped_column(String(10), nullable=False)
    city_id: Mapped[str] = mapped_column(String(8), nullable=False)
    cohort: Mapped[str] = mapped_column(String(16), nullable=False)
    rule_id: Mapped[UUID | None] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("ad_rules.rule_id", ondelete="SET NULL"), nullable=True
    )
    platform: Mapped[str] = mapped_column(String(16), nullable=False)
    sku_theme: Mapped[str] = mapped_column(String(48), nullable=False, default="GENERAL_SURGE")
    action: Mapped[str] = mapped_column(String(32), nullable=False)
    spike_score: Mapped[Decimal] = mapped_column(Numeric(5, 2), nullable=False)
    applied_multiplier: Mapped[Decimal] = mapped_column(Numeric(4, 2), nullable=False)
    request_payload: Mapped[dict[str, Any]] = mapped_column(JsonDictType, nullable=False)
    hmac_signature: Mapped[str | None] = mapped_column(String(128), nullable=True)
    http_status: Mapped[int | None] = mapped_column(Integer, nullable=True)
    response_body: Mapped[dict[str, Any] | None] = mapped_column(JsonDictType, nullable=True)
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    delivery_status: Mapped[str] = mapped_column(String(24), nullable=False)
    lease_until_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    latency_ms: Mapped[int | None] = mapped_column(Integer, nullable=True)
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now
    )


class SandboxAdCampaign(Base):
    __tablename__ = "sandbox_ad_campaigns"

    campaign_key: Mapped[str] = mapped_column(String(64), primary_key=True)
    platform: Mapped[str] = mapped_column(String(16), nullable=False)
    pin_code: Mapped[str] = mapped_column(String(10), nullable=False)
    external_adset_id: Mapped[str] = mapped_column(String(64), nullable=False)
    sku_theme: Mapped[str] = mapped_column(String(48), nullable=False, default="GENERAL_SURGE")
    base_budget_paise: Mapped[int] = mapped_column(BigInteger, nullable=False)
    current_budget_paise: Mapped[int] = mapped_column(BigInteger, nullable=False)
    current_multiplier: Mapped[Decimal] = mapped_column(
        Numeric(4, 2), nullable=False, default=Decimal("1.00")
    )
    last_idempotency_key: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    last_signature_verified: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now
    )


class SandboxProcessedWebhook(Base):
    __tablename__ = "sandbox_processed_webhooks"

    idempotency_key: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    campaign_key: Mapped[str] = mapped_column(
        String(64), ForeignKey("sandbox_ad_campaigns.campaign_key"), nullable=False
    )
    action: Mapped[str] = mapped_column(String(24), nullable=False)
    processed_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now
    )


class PendingBoostApproval(Base):
    __tablename__ = "pending_boost_approvals"

    approval_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True, default=uuid4)
    pin_code: Mapped[str] = mapped_column(
        String(10), ForeignKey("geo_holdout_assignments.pin_code"), nullable=False
    )
    city_id: Mapped[str] = mapped_column(String(8), nullable=False)
    rule_id: Mapped[UUID | None] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("ad_rules.rule_id", ondelete="SET NULL"), nullable=True
    )
    platform: Mapped[str] = mapped_column(String(16), nullable=False)
    sku_theme: Mapped[str] = mapped_column(String(48), nullable=False, default="GENERAL_SURGE")
    proposed_multiplier: Mapped[Decimal] = mapped_column(Numeric(4, 2), nullable=False)
    spike_score: Mapped[Decimal] = mapped_column(Numeric(5, 2), nullable=False)
    primary_driver: Mapped[str] = mapped_column(String(120), nullable=False)
    projected_hourly_spend_inr: Mapped[Decimal] = mapped_column(Numeric(10, 2), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="PENDING")
    expires_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    decided_by: Mapped[str | None] = mapped_column(String(80), nullable=True)
    decided_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now
    )


# ==============================================================================
# Cloud-Lite PostgreSQL Analytical Mirror ORM Tables (02_cloud_lite_olap.sql)
# ==============================================================================


class OlapGoldDemandScore(Base):
    __tablename__ = "olap_gold_demand_scores"

    city_id: Mapped[str] = mapped_column(String(8), primary_key=True)
    pin_code: Mapped[str] = mapped_column(String(10), primary_key=True)
    forecast_hour_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), primary_key=True)
    zone_name: Mapped[str] = mapped_column(String(80), nullable=False)
    lat: Mapped[float] = mapped_column(Float, nullable=False)
    lon: Mapped[float] = mapped_column(Float, nullable=False)
    cohort: Mapped[str] = mapped_column(String(16), nullable=False)
    temp_c: Mapped[float] = mapped_column(Float, nullable=False)
    precip_mm: Mapped[float] = mapped_column(Float, nullable=False)
    us_aqi: Mapped[int] = mapped_column(Integer, nullable=False)
    event_intensity: Mapped[float] = mapped_column(Float, nullable=False)
    predicted_orders: Mapped[float] = mapped_column(Float, nullable=False)
    counterfactual_baseline_orders: Mapped[float] = mapped_column(Float, nullable=False)
    exogenous_lift_pct: Mapped[float] = mapped_column(Float, nullable=False)
    spike_score: Mapped[float] = mapped_column(Float, nullable=False)
    recommended_multiplier: Mapped[float] = mapped_column(Float, nullable=False)
    primary_driver: Mapped[str] = mapped_column(String(120), nullable=False)
    primary_driver_category: Mapped[str] = mapped_column(String(16), nullable=False)
    top_drivers_json: Mapped[str] = mapped_column(Text, nullable=False)
    scoring_mode: Mapped[str] = mapped_column(String(32), nullable=False)
    model_version: Mapped[str] = mapped_column(String(64), nullable=False)
    scored_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class OlapHotOrdersMinute(Base):
    __tablename__ = "olap_hot_orders_minute"

    city_id: Mapped[str] = mapped_column(String(8), primary_key=True)
    pin_code: Mapped[str] = mapped_column(String(10), primary_key=True)
    cohort: Mapped[str] = mapped_column(String(16), primary_key=True)
    minute_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), primary_key=True)
    order_count: Mapped[int] = mapped_column(Integer, nullable=False)
    gmv_inr: Mapped[float] = mapped_column(Float, nullable=False)
    avg_active_multiplier: Mapped[float] = mapped_column(Float, nullable=False, default=1.0)
    updated_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class OlapHourlyActual(Base):
    __tablename__ = "olap_hourly_actuals"

    city_id: Mapped[str] = mapped_column(String(8), primary_key=True)
    cohort: Mapped[str] = mapped_column(String(16), primary_key=True)
    pin_code: Mapped[str] = mapped_column(String(10), primary_key=True)
    hour_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), primary_key=True)
    actual_orders: Mapped[int] = mapped_column(Integer, nullable=False)
    actual_gmv_inr: Mapped[float] = mapped_column(Float, nullable=False)
    avg_active_multiplier: Mapped[float] = mapped_column(Float, nullable=False, default=1.0)
    updated_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class OlapHourlyAdSpend(Base):
    __tablename__ = "olap_hourly_ad_spend"

    city_id: Mapped[str] = mapped_column(String(8), primary_key=True)
    cohort: Mapped[str] = mapped_column(String(16), primary_key=True)
    pin_code: Mapped[str] = mapped_column(String(10), primary_key=True)
    hour_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), primary_key=True)
    ad_spend_inr: Mapped[float] = mapped_column(Float, nullable=False)
    active_multiplier: Mapped[float] = mapped_column(Float, nullable=False, default=1.0)
    updated_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
