"""Single source of truth for GeoSurge causal POS demand physics and Cold-Start Prior.

Both `forecasting/backfill.py`, `forecasting/score.py` (Cold-Start Prior fallback), and
`ingestion/pos_simulator.py` import these pure functions so train and serve distributions
never drift. Implemented using only Python standard library modules.
"""

from __future__ import annotations

import math
import random
from dataclasses import dataclass
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")

# Bimodal Indian metro quick-commerce hourly demand seasonality curve (IST hour 0..23)
HOURLY_SEASONALITY_IST: tuple[float, ...] = (
    0.45,  # 00:00 late snacks
    0.30,  # 01:00
    0.22,  # 02:00 late-night trough
    0.22,  # 03:00
    0.22,  # 04:00
    0.25,  # 05:00
    0.48,  # 06:00 early milk/grocery
    0.82,  # 07:00
    1.12,  # 08:00 breakfast bump
    1.18,  # 09:00
    1.15,  # 10:00
    1.05,  # 11:00
    1.32,  # 12:00 lunch peak
    1.38,  # 13:00
    1.35,  # 14:00
    0.96,  # 15:00 afternoon dip
    0.92,  # 16:00
    1.08,  # 17:00 chai/snack ramp
    1.35,  # 18:00
    1.62,  # 19:00 evening/dinner surge
    1.70,  # 20:00
    1.68,  # 21:00
    1.58,  # 22:00
    0.92,  # 23:00
)

# Day-of-week seasonality (Monday=0 .. Sunday=6 in IST)
DOW_SEASONALITY_IST: tuple[float, ...] = (
    0.96,  # Mon
    0.97,  # Tue
    0.99,  # Wed
    1.02,  # Thu
    1.18,  # Fri
    1.25,  # Sat
    1.22,  # Sun
)


@dataclass(frozen=True)
class DemandFactors:
    """Decomposed multiplicative demand factors for a single (pin_code, hour_utc)."""

    ist_hour: int
    ist_dow: int
    is_meal_peak: bool
    seasonal_hour: float
    seasonal_dow: float
    m_rain: float
    m_heat: float
    m_aqi: float
    m_event: float
    m_ad: float
    baseline_orders: float
    organic_expected_orders: float
    expected_orders: float


@dataclass(frozen=True)
class ColdStartScoreResult:
    """Output of the Zero-POS Cold-Start Prior (< 14 days history, Doc 3 Section 3.4.1)."""

    predicted_orders: float
    counterfactual_baseline_orders: float
    exogenous_lift_pct: float
    spike_score: float
    recommended_multiplier: float
    primary_driver: str
    primary_driver_category: str
    top_drivers: list[dict[str, float | str]]
    scoring_mode: str = "COLD_START_PRIOR"
    model_version: str = "cold_start_prior_v1"


def to_ist(ts_utc: datetime) -> datetime:
    """Convert a UTC (or naive-assumed-UTC) datetime to Asia/Kolkata."""
    if ts_utc.tzinfo is None:
        ts_utc = ts_utc.replace(tzinfo=timezone.utc)
    return ts_utc.astimezone(IST)


def is_meal_peak_ist(ist_hour: int) -> bool:
    """Return True during lunch (12-14 IST) or evening/dinner (19-22 IST) peaks."""
    return (12 <= ist_hour <= 14) or (19 <= ist_hour <= 22)


def seasonal_hour_multiplier(ist_hour: int) -> float:
    return HOURLY_SEASONALITY_IST[ist_hour % 24]


def seasonal_dow_multiplier(ist_dow: int) -> float:
    return DOW_SEASONALITY_IST[ist_dow % 7]


def rain_multiplier(precip_mm: float, meal_peak: bool) -> float:
    """Non-linear rain surge multiplier M_rain (Doc 3 Section 3.1)."""
    effective_precip = max(0.0, precip_mm - 1.5)
    meal_boost = 1.25 if meal_peak else 1.0
    return 1.0 + 0.55 * (1.0 - math.exp(-effective_precip / 8.0)) * meal_boost


def heat_multiplier(apparent_temp_c: float, ist_hour: int) -> float:
    """Afternoon heatwave surge multiplier M_heat (11:00-17:00 IST)."""
    if 11 <= ist_hour <= 17:
        return 1.0 + 0.032 * max(0.0, apparent_temp_c - 36.0)
    return 1.0


def aqi_multiplier(us_aqi: float) -> float:
    """Severe AQI stay-indoor surge multiplier M_aqi."""
    clamped = min(1.0, max(0.0, (us_aqi - 180.0) / 150.0))
    return 1.0 + 0.22 * clamped


def event_multiplier(event_intensity: float) -> float:
    """Local event / festival / IPL surge multiplier M_event."""
    clamped = min(1.0, max(0.0, event_intensity))
    return 1.0 + 0.42 * clamped


def ad_conversion_lift(active_ad_multiplier: float) -> float:
    """Diminishing-returns ad-boost conversion elasticity M_ad (Doc 2 & Doc 3)."""
    return 1.0 + 0.30 * math.log(max(1.0, active_ad_multiplier))


def compute_demand_factors(
    baseline_hourly_orders: float,
    ts_utc: datetime,
    precip_mm: float = 0.0,
    apparent_temp_c: float = 28.0,
    us_aqi: float = 60.0,
    event_intensity: float = 0.0,
    active_ad_multiplier: float = 1.0,
) -> DemandFactors:
    """Compute decomposed causal multipliers and expected hourly orders."""
    ts_ist = to_ist(ts_utc)
    ist_hour = ts_ist.hour
    ist_dow = ts_ist.weekday()
    meal_peak = is_meal_peak_ist(ist_hour)

    s_hour = seasonal_hour_multiplier(ist_hour)
    s_dow = seasonal_dow_multiplier(ist_dow)
    m_rain = rain_multiplier(precip_mm, meal_peak)
    m_heat = heat_multiplier(apparent_temp_c, ist_hour)
    m_aqi = aqi_multiplier(us_aqi)
    m_event = event_multiplier(event_intensity)
    m_ad = ad_conversion_lift(active_ad_multiplier)

    y_base = baseline_hourly_orders * s_hour * s_dow
    y_organic = y_base * m_rain * m_heat * m_aqi * m_event
    y_total = y_organic * m_ad

    return DemandFactors(
        ist_hour=ist_hour,
        ist_dow=ist_dow,
        is_meal_peak=meal_peak,
        seasonal_hour=s_hour,
        seasonal_dow=s_dow,
        m_rain=m_rain,
        m_heat=m_heat,
        m_aqi=m_aqi,
        m_event=m_event,
        m_ad=m_ad,
        baseline_orders=y_base,
        organic_expected_orders=y_organic,
        expected_orders=y_total,
    )


def compute_expected_orders(
    baseline_hourly_orders: float,
    ts_utc: datetime,
    precip_mm: float = 0.0,
    apparent_temp_c: float = 28.0,
    us_aqi: float = 60.0,
    event_intensity: float = 0.0,
    active_ad_multiplier: float = 1.0,
) -> float:
    """Return expected hourly orders lambda_{p,t} per Doc 3 Section 3.1."""
    return compute_demand_factors(
        baseline_hourly_orders=baseline_hourly_orders,
        ts_utc=ts_utc,
        precip_mm=precip_mm,
        apparent_temp_c=apparent_temp_c,
        us_aqi=us_aqi,
        event_intensity=event_intensity,
        active_ad_multiplier=active_ad_multiplier,
    ).expected_orders


def sample_hourly_orders(expected_orders: float, rng: random.Random | None = None) -> int:
    """Sample realistic overdispersed orders around lambda_{p,t} (sigma ~= 0.08 * lambda)."""
    if expected_orders <= 0.0:
        return 0
    gen = rng or random
    sigma = max(1.0, 0.08 * expected_orders)
    sampled = gen.gauss(expected_orders, sigma)
    return max(0, int(round(sampled)))


def compute_spike_score(predicted_orders: float, counterfactual_baseline_orders: float) -> tuple[float, float]:
    """Compute (exogenous_lift_pct, volume-damped 0-100 spike_score) per Doc 3 Section 3.4."""
    exogenous_lift_pct = (
        (predicted_orders - counterfactual_baseline_orders)
        / max(counterfactual_baseline_orders, 10.0)
        * 100.0
    )
    w_vol = min(1.0, max(0.0, predicted_orders) / 60.0)
    raw_score = 100.0 * (max(0.0, exogenous_lift_pct) / 55.0) * w_vol
    spike_score = min(100.0, max(0.0, raw_score))
    return round(exogenous_lift_pct, 2), round(spike_score, 2)


def compute_recommended_multiplier(spike_score: float) -> float:
    """Map 0-100 spike_score to recommended ad budget multiplier [1.00, 2.50]."""
    if spike_score < 50.0:
        return 1.00
    multiplier = 1.0 + 1.5 * ((min(100.0, spike_score) - 50.0) / 50.0)
    return round(min(2.50, max(1.00, multiplier)), 2)


def compute_cold_start_prior(
    baseline_hourly_orders: float,
    ts_utc: datetime,
    precip_mm: float = 0.0,
    apparent_temp_c: float = 28.0,
    us_aqi: float = 60.0,
    event_intensity: float = 0.0,
    event_name: str | None = None,
) -> ColdStartScoreResult:
    """Compute full Zero-POS Cold-Start Prior prediction and driver attribution (Doc 3 Section 3.4.1)."""
    factors = compute_demand_factors(
        baseline_hourly_orders=baseline_hourly_orders,
        ts_utc=ts_utc,
        precip_mm=precip_mm,
        apparent_temp_c=apparent_temp_c,
        us_aqi=us_aqi,
        event_intensity=event_intensity,
        active_ad_multiplier=1.0,
    )
    y_base = factors.baseline_orders
    y_actual = factors.organic_expected_orders
    lift_pct, spike_score = compute_spike_score(y_actual, y_base)
    rec_mult = compute_recommended_multiplier(spike_score)

    total_lift_orders = max(0.0, y_actual - y_base)
    raw_contributions = [
        (
            "RAIN",
            "precip_mm",
            f"Heavy Rainfall ({precip_mm:.1f} mm/hr)" if precip_mm >= 7.5 else f"Rainfall ({precip_mm:.1f} mm/hr)",
            max(0.0, factors.m_rain - 1.0),
        ),
        (
            "HEAT",
            "apparent_temp_c",
            f"Afternoon Heatwave ({apparent_temp_c:.1f} C)",
            max(0.0, factors.m_heat - 1.0),
        ),
        (
            "AQI",
            "us_aqi",
            f"Severe Air Quality (AQI {int(round(us_aqi))})",
            max(0.0, factors.m_aqi - 1.0),
        ),
        (
            "EVENT",
            "event_intensity",
            event_name or f"Local Event Surge ({event_intensity:.2f})",
            max(0.0, factors.m_event - 1.0),
        ),
    ]

    weight_sum = sum(weight for _, _, _, weight in raw_contributions)
    top_drivers: list[dict[str, float | str]] = []
    if weight_sum > 0.0 and total_lift_orders > 0.0:
        for category, feature, label, weight in sorted(
            raw_contributions, key=lambda item: item[3], reverse=True
        ):
            if weight <= 0.0:
                continue
            impact = round(total_lift_orders * (weight / weight_sum), 2)
            top_drivers.append(
                {
                    "driver": label,
                    "feature": feature,
                    "category": category,
                    "impact_orders": impact,
                }
            )

    if spike_score < 20.0 or not top_drivers:
        primary_driver = "Normal Baseline Demand"
        primary_category = "NONE"
    else:
        primary_driver = str(top_drivers[0]["driver"])
        primary_category = str(top_drivers[0]["category"])

    return ColdStartScoreResult(
        predicted_orders=round(y_actual, 2),
        counterfactual_baseline_orders=round(y_base, 2),
        exogenous_lift_pct=lift_pct,
        spike_score=spike_score,
        recommended_multiplier=rec_mult,
        primary_driver=primary_driver,
        primary_driver_category=primary_category,
        top_drivers=top_drivers[:3],
    )


def select_sku_category_for_conditions(
    precip_mm: float,
    apparent_temp_c: float,
    us_aqi: float,
    event_intensity: float,
    rng: random.Random | None = None,
) -> str:
    """Sample a plausible quick-commerce SKU category given current exogenous conditions."""
    gen = rng or random
    roll = gen.random()
    if precip_mm >= 5.0:
        if roll < 0.55:
            return "HOT_FOOD_BEVERAGE"
        if roll < 0.78:
            return "RAINWEAR_UMBRELLA"
        return "GROCERY_ESSENTIALS"
    if apparent_temp_c >= 36.0:
        if roll < 0.58:
            return "COLD_DRINKS_ICE_CREAM"
        return "GROCERY_ESSENTIALS"
    if us_aqi >= 200.0:
        if roll < 0.45:
            return "AIR_CARE_HEALTH"
        return "GROCERY_ESSENTIALS"
    if event_intensity >= 0.5:
        if roll < 0.55:
            return "SNACKS_PARTY"
        if roll < 0.80:
            return "HOT_FOOD_BEVERAGE"
        return "COLD_DRINKS_ICE_CREAM"
    if roll < 0.35:
        return "GROCERY_ESSENTIALS"
    if roll < 0.65:
        return "HOT_FOOD_BEVERAGE"
    if roll < 0.85:
        return "SNACKS_PARTY"
    return "COLD_DRINKS_ICE_CREAM"
