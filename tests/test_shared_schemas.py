"""Step 1.1 Verification Gate: spatial pins, Pydantic schemas, causal physics, and POS adapters."""

from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from shared import load_events_calendar_raw, load_pincodes_by_code, load_pincodes_raw
from shared.causal_demand import (
    ad_conversion_lift,
    compute_cold_start_prior,
    compute_expected_orders,
    compute_recommended_multiplier,
    compute_spike_score,
)
from shared.pos_adapters import POSAdapterError, normalize_pos_payload
from shared.schemas import (
    AdRuleCreate,
    DLQEvent,
    LocalEvent,
    OrderEvent,
    PinCodeConfig,
    WeatherEvent,
)


def test_pincodes_master_stratification_and_spillover_isolation() -> None:
    raw_pins = load_pincodes_raw()
    assert len(raw_pins) == 30

    pins = [PinCodeConfig.model_validate(row) for row in raw_pins]
    unique_codes = {pin.pin_code for pin in pins}
    assert len(unique_codes) == 30

    cohort_counts = Counter(pin.cohort.value for pin in pins)
    assert cohort_counts == {"TREATMENT": 15, "CONTROL": 15}

    city_counts = Counter(pin.city_id.value for pin in pins)
    assert city_counts == {"BLR": 10, "BOM": 10, "DEL": 10}

    city_cohort_counts = Counter((pin.city_id.value, pin.cohort.value) for pin in pins)
    for city in ("BLR", "BOM", "DEL"):
        assert city_cohort_counts[(city, "TREATMENT")] == 5
        assert city_cohort_counts[(city, "CONTROL")] == 5

    by_code = {pin.pin_code: pin for pin in pins}
    for pin in pins:
        if pin.cohort.value == "CONTROL":
            assert pin.spillover_pin_codes == []
        else:
            assert len(pin.spillover_pin_codes) >= 1
            for spillover in pin.spillover_pin_codes:
                assert spillover != pin.pin_code
                assert spillover in by_code
                target = by_code[spillover]
                assert target.cohort.value == "TREATMENT", (
                    f"Spillover pin {spillover} for {pin.pin_code} must never be CONTROL"
                )
                assert target.city_id == pin.city_id


def test_events_calendar_validates_against_local_event_schema() -> None:
    raw_events = load_events_calendar_raw()
    assert len(raw_events) >= 10
    for row in raw_events:
        payload = {"event_ts_utc": row["starts_at_utc"], **row}
        event = LocalEvent.model_validate(payload)
        assert event.starts_at_utc.tzinfo == timezone.utc
        assert event.ends_at_utc > event.starts_at_utc


def test_pydantic_event_contracts_and_rejections() -> None:
    now_utc = datetime(2026, 11, 25, 14, 0, tzinfo=timezone.utc)

    weather = WeatherEvent(
        event_ts_utc=now_utc,
        pin_code="400053",
        city_id="BOM",
        temp_c=27.4,
        apparent_temp_c=31.2,
        precip_mm=18.6,
        rain_mm=18.6,
        humidity_pct=89.0,
        wind_kmh=24.5,
        weather_code=65,
        pm25_ugm3=42.1,
        us_aqi=117,
        is_forecast=False,
    )
    assert weather.event_ts_utc.tzinfo == timezone.utc

    # Negative precipitation must fail validation
    with pytest.raises(ValidationError):
        WeatherEvent(
            event_ts_utc=now_utc,
            pin_code="400053",
            city_id="BOM",
            temp_c=27.0,
            apparent_temp_c=30.0,
            precip_mm=-2.0,
            rain_mm=0.0,
            humidity_pct=80.0,
            wind_kmh=10.0,
            weather_code=3,
            pm25_ugm3=30.0,
            us_aqi=80,
        )

    # Forecast without forecast_issued_at_utc must fail
    with pytest.raises(ValidationError):
        WeatherEvent(
            event_ts_utc=now_utc,
            pin_code="400053",
            city_id="BOM",
            temp_c=27.0,
            apparent_temp_c=30.0,
            precip_mm=0.0,
            rain_mm=0.0,
            humidity_pct=70.0,
            wind_kmh=10.0,
            weather_code=1,
            pm25_ugm3=25.0,
            us_aqi=75,
            is_forecast=True,
            forecast_issued_at_utc=None,
        )

    # City-wide event cannot also set a pin_code
    with pytest.raises(ValidationError):
        LocalEvent(
            event_ts_utc=now_utc,
            pin_code="400053",
            city_id="BOM",
            event_category="CRICKET_MATCH",
            event_name="MI vs CSK",
            intensity_score=0.85,
            starts_at_utc=now_utc,
            ends_at_utc=datetime(2026, 11, 25, 17, 30, tzinfo=timezone.utc),
            is_city_wide=True,
        )

    # Hysteresis gap enforcement: reset_threshold <= trigger_threshold - 10
    valid_rule = AdRuleCreate(
        name="Mumbai Monsoon Surge",
        city_id="BOM",
        trigger_threshold=75.0,
        reset_threshold=60.0,
    )
    assert valid_rule.reset_threshold == 60.0

    with pytest.raises(ValidationError):
        AdRuleCreate(
            name="Bad Gap Rule",
            city_id="BOM",
            trigger_threshold=75.0,
            reset_threshold=70.0,
        )

    dlq = DLQEvent(
        source_topic="weather.raw.hourly",
        producer_service="weather_poller",
        error_type="ValidationError",
        error_message="precip_mm must be >= 0",
        raw_payload='{"precip_mm": -1}',
    )
    assert dlq.failed_at_utc.tzinfo == timezone.utc


def test_causal_demand_physics_and_cold_start_prior() -> None:
    # 14:30 UTC == 20:00 IST (dinner peak)
    dinner_utc = datetime(2026, 11, 25, 14, 30, tzinfo=timezone.utc)
    baseline = compute_expected_orders(190.0, dinner_utc)
    storm = compute_expected_orders(190.0, dinner_utc, precip_mm=20.0)
    assert storm > baseline * 1.50

    # Ad elasticity at 2.0x should yield +20.8% lift (1 + 0.30 * ln(2) ~= 1.2079)
    assert pytest.approx(ad_conversion_lift(2.0), rel=1e-3) == 1.207944

    # Cold-Start Prior populates baseline, predicted, spike score, multiplier & RAIN driver
    prior = compute_cold_start_prior(
        baseline_hourly_orders=190.0,
        ts_utc=dinner_utc,
        precip_mm=24.5,
    )
    assert prior.scoring_mode == "COLD_START_PRIOR"
    assert prior.predicted_orders > prior.counterfactual_baseline_orders
    assert prior.spike_score >= 75.0
    assert prior.recommended_multiplier > 1.5
    assert prior.primary_driver_category == "RAIN"
    assert len(prior.top_drivers) >= 1

    # Low-volume 3 AM IST noise damping check
    lift_pct, damped_score = compute_spike_score(predicted_orders=18.0, counterfactual_baseline_orders=12.0)
    assert lift_pct == 50.0
    assert damped_score < 30.0
    assert compute_recommended_multiplier(damped_score) == 1.00


def test_pos_adapters_shopify_petpooja_urbanpiper_and_native() -> None:
    lookup = load_pincodes_by_code()

    shopify_event = normalize_pos_payload(
        "shopify",
        {
            "id": 987654321,
            "created_at": "2026-11-25T14:03:12Z",
            "total_price": "645.50",
            "shipping_address": {"zip": "400053"},
            "line_items": [
                {"title": "Masala Chai Flask", "quantity": 2},
                {"title": "Samosa Box", "quantity": 1},
            ],
        },
        lookup,
    )
    assert isinstance(shopify_event, OrderEvent)
    assert shopify_event.order_id == "shopify-987654321"
    assert shopify_event.city_id.value == "BOM"
    assert shopify_event.cohort.value == "TREATMENT"
    assert shopify_event.sku_category.value == "HOT_FOOD_BEVERAGE"
    assert shopify_event.item_count == 3
    assert shopify_event.is_simulated is False

    petpooja_event = normalize_pos_payload(
        "petpooja",
        {
            "properties": {
                "Customer": {"pincode": "560037"},
                "Order": {"orderID": "PP-4410", "created_on": "2026-11-25T14:10:00+05:30", "total": "420.00"},
                "OrderItem": [{"name": "Cold Coffee", "quantity": 2}],
            }
        },
        lookup,
    )
    assert petpooja_event.order_id == "petpooja-PP-4410"
    assert petpooja_event.city_id.value == "BLR"
    assert petpooja_event.cohort.value == "CONTROL"
    assert petpooja_event.sku_category.value == "COLD_DRINKS_ICE_CREAM"
    assert petpooja_event.event_ts_utc.tzinfo == timezone.utc

    urbanpiper_event = normalize_pos_payload(
        "urbanpiper",
        {
            "customer": {"address": {"pin": "110016"}},
            "order": {
                "details": {"id": "UP-9001", "created": 1764079392000, "order_total": 890.0},
                "items": [{"title": "N95 Air Mask Pack", "quantity": 2}],
            },
        },
        lookup,
    )
    assert urbanpiper_event.order_id == "urbanpiper-UP-9001"
    assert urbanpiper_event.city_id.value == "DEL"
    assert urbanpiper_event.cohort.value == "TREATMENT"
    assert urbanpiper_event.sku_category.value == "AIR_CARE_HEALTH"

    # Untracked pin code must raise POSAdapterError
    with pytest.raises(POSAdapterError):
        normalize_pos_payload(
            "shopify",
            {
                "id": 111,
                "total_price": "200.00",
                "shipping_address": {"zip": "700001"},
            },
            lookup,
        )
