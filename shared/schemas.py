"""Frozen Pydantic v2 event, spatial reference, and API schemas for GeoSurge."""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class CityId(str, Enum):
    BLR = "BLR"
    BOM = "BOM"
    DEL = "DEL"


class Cohort(str, Enum):
    TREATMENT = "TREATMENT"
    CONTROL = "CONTROL"


class EventCategory(str, Enum):
    CRICKET_MATCH = "CRICKET_MATCH"
    FESTIVAL = "FESTIVAL"
    CONCERT = "CONCERT"
    CORPORATE_EVENT = "CORPORATE_EVENT"
    LOCAL_SURGE = "LOCAL_SURGE"


class DriverCategory(str, Enum):
    RAIN = "RAIN"
    HEAT = "HEAT"
    AQI = "AQI"
    EVENT = "EVENT"
    NONE = "NONE"


class SkuCategory(str, Enum):
    HOT_FOOD_BEVERAGE = "HOT_FOOD_BEVERAGE"
    COLD_DRINKS_ICE_CREAM = "COLD_DRINKS_ICE_CREAM"
    RAINWEAR_UMBRELLA = "RAINWEAR_UMBRELLA"
    AIR_CARE_HEALTH = "AIR_CARE_HEALTH"
    SNACKS_PARTY = "SNACKS_PARTY"
    GROCERY_ESSENTIALS = "GROCERY_ESSENTIALS"


class AdPlatform(str, Enum):
    META = "META"
    GOOGLE = "GOOGLE"
    BOTH = "BOTH"


class ExecutionMode(str, Enum):
    SHADOW = "SHADOW"
    APPROVAL_REQUIRED = "APPROVAL_REQUIRED"
    AUTONOMOUS = "AUTONOMOUS"


def _ensure_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


class PinCodeConfig(BaseModel):
    """Master spatial reference record loaded from shared/pincodes.json."""

    model_config = ConfigDict(extra="forbid")

    pin_code: str = Field(..., pattern=r"^\d{6}$")
    city_id: CityId
    zone_name: str = Field(..., min_length=2, max_length=80)
    lat: float = Field(..., ge=6.0, le=37.0)
    lon: float = Field(..., ge=68.0, le=98.0)
    cohort: Cohort
    baseline_hourly_orders: float = Field(..., ge=50.0, le=500.0)
    avg_order_value_inr: float = Field(..., ge=100.0, le=5000.0)
    dark_store_capacity_hr: int = Field(..., ge=50, le=5000)
    spillover_pin_codes: list[str] = Field(default_factory=list)

    @field_validator("spillover_pin_codes")
    @classmethod
    def validate_spillover_codes(cls, codes: list[str]) -> list[str]:
        for code in codes:
            if not code.isdigit() or len(code) != 6:
                raise ValueError(f"Invalid spillover pin_code: {code}")
        return codes


class WeatherEvent(BaseModel):
    """Frozen Kafka contract for topic `weather.raw.hourly` (Doc 2 Section 2.3)."""

    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(default_factory=lambda: str(uuid4()))
    event_ts_utc: datetime
    ingested_at_utc: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    pin_code: str = Field(..., pattern=r"^\d{6}$")
    city_id: CityId
    temp_c: float = Field(..., ge=-10.0, le=60.0)
    apparent_temp_c: float = Field(..., ge=-15.0, le=65.0)
    precip_mm: float = Field(..., ge=0.0, le=500.0)
    rain_mm: float = Field(..., ge=0.0, le=500.0)
    humidity_pct: float = Field(..., ge=0.0, le=100.0)
    wind_kmh: float = Field(..., ge=0.0, le=250.0)
    weather_code: int = Field(..., ge=0, le=99)
    pm25_ugm3: float = Field(..., ge=0.0, le=2000.0)
    us_aqi: int = Field(..., ge=0, le=1000)
    is_forecast: bool = False
    forecast_issued_at_utc: datetime | None = None
    source: str = Field(default="open-meteo", min_length=2, max_length=40)

    @field_validator("event_ts_utc", "ingested_at_utc", "forecast_issued_at_utc", mode="after")
    @classmethod
    def normalize_utc(cls, value: datetime | None) -> datetime | None:
        return _ensure_utc(value)

    @model_validator(mode="after")
    def validate_forecast_fields(self) -> WeatherEvent:
        if self.is_forecast and self.forecast_issued_at_utc is None:
            raise ValueError("forecast_issued_at_utc is required when is_forecast=True")
        return self


class LocalEvent(BaseModel):
    """Frozen Kafka contract for topic `events.local.feed` (Doc 2 Section 2.3)."""

    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(default_factory=lambda: str(uuid4()))
    event_ts_utc: datetime
    pin_code: str | None = Field(default=None, pattern=r"^\d{6}$")
    city_id: CityId
    event_category: EventCategory
    event_name: str = Field(..., min_length=2, max_length=160)
    intensity_score: float = Field(..., ge=0.0, le=1.0)
    starts_at_utc: datetime
    ends_at_utc: datetime
    is_city_wide: bool = True

    @field_validator("event_ts_utc", "starts_at_utc", "ends_at_utc", mode="after")
    @classmethod
    def normalize_utc(cls, value: datetime) -> datetime:
        return _ensure_utc(value)  # type: ignore[return-value]

    @model_validator(mode="after")
    def validate_spatial_and_window(self) -> LocalEvent:
        if self.is_city_wide and self.pin_code is not None:
            raise ValueError("pin_code must be None when is_city_wide is True")
        if not self.is_city_wide and self.pin_code is None:
            raise ValueError("pin_code is required when is_city_wide is False")
        if self.ends_at_utc <= self.starts_at_utc:
            raise ValueError("ends_at_utc must be strictly after starts_at_utc")
        return self


class OrderEvent(BaseModel):
    """Frozen Kafka contract for topic `orders.pos.stream` (Doc 2 Section 2.3)."""

    model_config = ConfigDict(extra="forbid")

    order_id: str = Field(default_factory=lambda: f"ord-{uuid4()}")
    event_ts_utc: datetime
    pin_code: str = Field(..., pattern=r"^\d{6}$")
    city_id: CityId
    cohort: Cohort
    sku_category: SkuCategory = SkuCategory.GROCERY_ESSENTIALS
    order_value_inr: float = Field(..., gt=0.0, le=100000.0)
    item_count: int = Field(..., ge=1, le=200)
    active_ad_multiplier: float = Field(default=1.0, ge=1.0, le=5.0)
    is_simulated: bool = True

    @field_validator("event_ts_utc", mode="after")
    @classmethod
    def normalize_utc(cls, value: datetime) -> datetime:
        return _ensure_utc(value)  # type: ignore[return-value]


class DLQEvent(BaseModel):
    """Frozen Kafka contract for topic `dlq.ingestion.errors` (Doc 2 Section 2.3)."""

    model_config = ConfigDict(extra="forbid")

    error_id: str = Field(default_factory=lambda: str(uuid4()))
    failed_at_utc: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    source_topic: str = Field(..., min_length=3, max_length=80)
    producer_service: str = Field(..., min_length=2, max_length=64)
    error_type: str = Field(..., min_length=2, max_length=80)
    error_message: str = Field(..., min_length=1, max_length=2000)
    raw_payload: str

    @field_validator("failed_at_utc", mode="after")
    @classmethod
    def normalize_utc(cls, value: datetime) -> datetime:
        return _ensure_utc(value)  # type: ignore[return-value]


class AdRuleCreate(BaseModel):
    """Shared validation contract for creating hysteresis ad-trigger rules (Doc 4)."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(..., min_length=3, max_length=120)
    city_id: Literal["BLR", "BOM", "DEL", "ALL"] = "ALL"
    pin_code: str | None = Field(default=None, pattern=r"^\d{6}$")
    platform: AdPlatform = AdPlatform.BOTH
    driver_filter: Literal["ANY", "RAIN", "HEAT", "AQI", "EVENT"] = "ANY"
    target_sku_theme: str = Field(default="GENERAL_SURGE", min_length=2, max_length=48)
    execution_mode: ExecutionMode = ExecutionMode.AUTONOMOUS
    approval_ttl_minutes: int = Field(default=15, ge=5, le=60)
    trigger_threshold: float = Field(..., ge=40.0, le=99.0)
    reset_threshold: float = Field(..., ge=10.0, le=89.0)
    cooldown_minutes: int = Field(default=120, ge=15, le=1440)
    max_multiplier: float = Field(default=2.0, ge=1.05, le=2.5)
    priority: int = Field(default=10, ge=1, le=100)
    is_enabled: bool = True

    @model_validator(mode="after")
    def validate_hysteresis_gap(self) -> AdRuleCreate:
        if self.reset_threshold > self.trigger_threshold - 10.0:
            raise ValueError("reset_threshold must be <= trigger_threshold - 10.0")
        return self


class StoreCapacityIngest(BaseModel):
    """Payload contract for POST /api/v1/ingest/store-capacity (Doc 4 Section 4.3)."""

    model_config = ConfigDict(extra="forbid")

    pin_code: str = Field(..., pattern=r"^\d{6}$")
    utilization_pct: float | None = Field(default=None, ge=0.0, le=150.0)
    rider_eta_min: int | None = Field(default=None, ge=1, le=240)
    is_unserviceable: bool | None = None


class ApprovalDecisionRequest(BaseModel):
    """Payload contract for POST /api/v1/approvals/{approval_id}/decision."""

    model_config = ConfigDict(extra="forbid")

    approval_id: UUID | None = None
    decision: Literal["APPROVE", "REJECT"]
    decided_by: str = Field(..., min_length=2, max_length=80)
