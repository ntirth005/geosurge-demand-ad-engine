"""Async SQLAlchemy engine, session dependency, and idempotent startup seeder."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from decimal import Decimal
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from engine.config import EngineSettings, get_settings
from engine.db.models import (
    AdRule,
    GeoHoldoutAssignment,
    PinCodeState,
    SandboxAdCampaign,
)
from shared import load_pincodes_raw

_engine: AsyncEngine | None = None
_session_factory: async_sessionmaker[AsyncSession] | None = None


def init_postgres_engine(settings: EngineSettings | None = None) -> AsyncEngine:
    """Create (or return) the singleton async SQLAlchemy engine."""
    global _engine, _session_factory
    if _engine is None:
        cfg = settings or get_settings()
        url = cfg.async_database_url
        kwargs: dict[str, Any] = {"echo": False, "pool_pre_ping": True}
        if not url.startswith("sqlite"):
            kwargs["pool_size"] = 10
            kwargs["max_overflow"] = 10
        _engine = create_async_engine(url, **kwargs)
        _session_factory = async_sessionmaker(
            bind=_engine,
            class_=AsyncSession,
            expire_on_commit=False,
        )
    return _engine


def get_session_factory() -> async_sessionmaker[AsyncSession]:
    """Return initialized async session factory."""
    if _session_factory is None:
        init_postgres_engine()
    assert _session_factory is not None
    return _session_factory


async def dispose_postgres_engine() -> None:
    """Close Postgres connection pool cleanly on shutdown."""
    global _engine, _session_factory
    if _engine is not None:
        await _engine.dispose()
        _engine = None
        _session_factory = None


async def get_db_session() -> AsyncGenerator[AsyncSession, None]:
    """FastAPI dependency yielding an async SQLAlchemy session."""
    factory = get_session_factory()
    async with factory() as session:
        yield session


async def ensure_reference_seed(session: AsyncSession) -> None:
    """Idempotently seed 30 pins, 30 IDLE states, and 60 sandbox campaigns if empty."""
    existing_count = await session.scalar(select(func.count()).select_from(GeoHoldoutAssignment))
    if existing_count and existing_count >= 30:
        return

    pins = load_pincodes_raw()
    for pin in pins:
        code = str(pin["pin_code"])
        if await session.get(GeoHoldoutAssignment, code) is None:
            session.add(
                GeoHoldoutAssignment(
                    pin_code=code,
                    city_id=str(pin["city_id"]),
                    zone_name=str(pin["zone_name"]),
                    cohort=str(pin["cohort"]),
                    daily_base_budget_inr=Decimal("5000.00"),
                    daily_cap_inr=Decimal("2500.00"),
                    dark_store_capacity_hr=int(pin.get("dark_store_capacity_hr", 380)),
                    max_capacity_utilization_pct=Decimal("85.00"),
                    max_rider_eta_min=35,
                    spillover_pin_codes=list(pin.get("spillover_pin_codes", [])),
                )
            )
        if await session.get(PinCodeState, code) is None:
            session.add(PinCodeState(pin_code=code, current_state="IDLE"))

        for platform in ("META", "GOOGLE"):
            key = f"{platform}:{code}"
            if await session.get(SandboxAdCampaign, key) is None:
                prefix = "adset" if platform == "META" else "budget"
                session.add(
                    SandboxAdCampaign(
                        campaign_key=key,
                        platform=platform,
                        pin_code=code,
                        external_adset_id=f"{prefix}_{code}_GENERAL_SURGE",
                        sku_theme="GENERAL_SURGE",
                        base_budget_paise=500000,
                        current_budget_paise=500000,
                        current_multiplier=Decimal("1.00"),
                    )
                )

    rule_count = await session.scalar(select(func.count()).select_from(AdRule))
    if not rule_count:
        from uuid import UUID

        starter_rules = [
            AdRule(
                rule_id=UUID("11111111-1111-4111-8111-111111111101"),
                name="Monsoon Rain Surge — Hot Beverages & Rainwear",
                city_id="ALL",
                pin_code=None,
                platform="BOTH",
                driver_filter="RAIN",
                target_sku_theme="HOT_BEVERAGES_RAINWEAR",
                execution_mode="AUTONOMOUS",
                approval_ttl_minutes=15,
                trigger_threshold=Decimal("75.00"),
                reset_threshold=Decimal("60.00"),
                cooldown_minutes=120,
                max_multiplier=Decimal("2.00"),
                priority=30,
                is_enabled=True,
            ),
            AdRule(
                rule_id=UUID("11111111-1111-4111-8111-111111111102"),
                name="Summer Heatwave — Cold Drinks & Ice Cream",
                city_id="ALL",
                pin_code=None,
                platform="BOTH",
                driver_filter="HEAT",
                target_sku_theme="COLD_DRINKS_SUMMER",
                execution_mode="AUTONOMOUS",
                approval_ttl_minutes=15,
                trigger_threshold=Decimal("72.00"),
                reset_threshold=Decimal("58.00"),
                cooldown_minutes=120,
                max_multiplier=Decimal("1.85"),
                priority=25,
                is_enabled=True,
            ),
            AdRule(
                rule_id=UUID("11111111-1111-4111-8111-111111111103"),
                name="Severe AQI Stay-Indoor — Air Care & Essentials",
                city_id="DEL",
                pin_code=None,
                platform="META",
                driver_filter="AQI",
                target_sku_theme="AIR_CARE_INDOOR",
                execution_mode="APPROVAL_REQUIRED",
                approval_ttl_minutes=15,
                trigger_threshold=Decimal("70.00"),
                reset_threshold=Decimal("55.00"),
                cooldown_minutes=120,
                max_multiplier=Decimal("1.75"),
                priority=20,
                is_enabled=True,
            ),
            AdRule(
                rule_id=UUID("11111111-1111-4111-8111-111111111104"),
                name="General Metro Demand Surge Fallback",
                city_id="ALL",
                pin_code=None,
                platform="BOTH",
                driver_filter="ANY",
                target_sku_theme="GENERAL_SURGE",
                execution_mode="AUTONOMOUS",
                approval_ttl_minutes=15,
                trigger_threshold=Decimal("78.00"),
                reset_threshold=Decimal("62.00"),
                cooldown_minutes=120,
                max_multiplier=Decimal("1.90"),
                priority=10,
                is_enabled=True,
            ),
        ]
        session.add_all(starter_rules)

    await session.commit()
