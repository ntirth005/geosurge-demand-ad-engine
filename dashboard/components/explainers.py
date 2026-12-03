"""Plain-English explainability helpers for GeoSurge Command Center views."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

IST_ZONE = ZoneInfo("Asia/Kolkata")

SERVICE_ROLES: dict[str, dict[str, str]] = {
    "postgres": {
        "title": "PostgreSQL 17 (Brain / State)",
        "role": "Stores active hysteresis rules, pin-code state (IDLE / BOOST_ACTIVE / COOLDOWN), daily spend caps, approval queue, and webhook audit logs.",
    },
    "clickhouse": {
        "title": "ClickHouse (Real-Time Analytics)",
        "role": "Serves sub-50ms demand scores, 15-minute live order velocity, and Treatment vs. Control GMV analytics for iROAS.",
    },
    "kafka": {
        "title": "Apache Kafka (Live Event Bus)",
        "role": "Streams live Open-Meteo weather updates, local events, and incoming POS orders in real time.",
    },
    "iceberg_rest": {
        "title": "Iceberg REST Catalog (Lakehouse)",
        "role": "Manages Bronze, Silver, and Gold time-travel tables for historical training and feature engineering.",
    },
    "seaweedfs": {
        "title": "SeaweedFS S3 (Object Storage)",
        "role": "Stores Parquet lakehouse files, Spark streaming checkpoints, and trained LightGBM model artifacts.",
    },
    "ad_sandbox": {
        "title": "Ad Sandbox (Meta & Google Sim)",
        "role": "Simulates Meta v27.0 and Google Ads v26 APIs—verifying HMAC-SHA256 signatures and updating campaign budgets & SKU themes.",
    },
}


def to_ist_str(raw_ts: Any) -> str:
    """Format an ISO UTC timestamp string into readable IST."""
    if not raw_ts:
        return "N/A"
    try:
        dt = datetime.fromisoformat(str(raw_ts).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(IST_ZONE).strftime("%Y-%m-%d %H:%M:%S IST")
    except Exception:
        return str(raw_ts)


def format_shap_feature_label(feature: str) -> str:
    """Translate technical ML feature names into readable labels."""
    mapping = {
        "precip_mm": "Current Rainfall (mm/hr)",
        "precip_rolling_3h": "3-Hour Rolling Rain (mm)",
        "humidity_pct": "Relative Humidity (%)",
        "temp_c": "Temperature (°C)",
        "apparent_temp_c": "Feels-Like Temp (°C)",
        "temp_anomaly_city_c": "City Heat Anomaly (°C)",
        "us_aqi": "Air Quality Index (US AQI)",
        "event_intensity": "Local Event / Match Intensity",
        "wind_kmh": "Wind Speed (km/h)",
        "orders_lag_24h": "Orders 24h Ago",
        "orders_lag_168h": "Orders 7 Days Ago",
        "ist_hour": "Hour of Day (IST)",
        "is_weekend": "Weekend Flag",
    }
    return mapping.get(feature, feature.replace("_", " ").title())


def build_pin_under_the_hood_steps(pin: dict[str, Any]) -> dict[str, Any]:
    """Produce a plain-English 4-stage trace of how a single pin was scored and decided."""
    pin_code = str(pin.get("pin_code", ""))
    zone = str(pin.get("zone_name", ""))
    cohort = str(pin.get("cohort", "CONTROL")).upper()
    state = str(pin.get("current_state", "IDLE")).upper()

    pred = float(pin.get("predicted_orders", 0.0))
    base = float(pin.get("counterfactual_baseline_orders", 0.0))
    extra_orders = round(pred - base, 1)
    lift_pct = float(pin.get("exogenous_lift_pct", 0.0))
    score = float(pin.get("spike_score", 0.0))
    rec_mult = float(pin.get("recommended_multiplier", 1.0))
    active_mult = float(pin.get("active_multiplier", 1.0))

    temp_c = float(pin.get("temp_c", 0.0))
    precip_mm = float(pin.get("precip_mm", 0.0))
    us_aqi = int(pin.get("us_aqi", 0) or 0)
    event_intensity = float(pin.get("event_intensity", 0.0))

    util_pct = float(pin.get("live_capacity_utilization_pct", 0.0))
    eta_min = int(pin.get("live_rider_eta_min", 15) or 15)
    unserviceable = bool(pin.get("is_store_unserviceable", False))
    hot_15m = int(pin.get("hot_orders_15m", 0) or 0)
    supply_ok = (not unserviceable) and util_pct < 85.0 and eta_min <= 35

    scoring_mode = str(pin.get("scoring_mode", "LGBM"))
    model_ver = str(pin.get("model_version", "unknown"))
    driver = str(pin.get("primary_driver", "Normal Baseline"))
    driver_cat = str(pin.get("primary_driver_category", "NONE"))
    sku_theme = pin.get("active_sku_theme") or "None (default catalog)"

    # Stage 1: Signals
    signals_summary = (
        f"Observed **{precip_mm:.1f} mm/hr rain**, **{temp_c:.1f}°C**, "
        f"**US AQI {us_aqi}**, and **event intensity {event_intensity:.2f}**. "
        f"Top detected trigger: **{driver}** (`{driver_cat}`)."
    )

    # Stage 2: Counterfactual AI
    mode_note = (
        "trained LightGBM model"
        if scoring_mode == "LGBM"
        else "Zero-POS Cold-Start Prior (<14 days history fallback)"
    )
    ml_summary = (
        f"Using the **{mode_note}** (`{model_ver}`), GeoSurge asks two questions for **{zone} ({pin_code})**:  \n"
        f"1. **Normal day (weather/events zeroed out):** `{base:.1f} orders/hr`  \n"
        f"2. **With current weather & events:** `{pred:.1f} orders/hr`  \n"
        f"That difference (**`{extra_orders:+.1f}` extra orders/hr**, or **`{lift_pct:+.1f}%` exogenous lift**) "
        f"maps to **Spike Score `{score:.1f} / 100`** and a raw recommended ad boost of **`{rec_mult:.2f}x`**."
    )

    # Stage 3: Guardrails & Hysteresis
    guardrail_reasons: list[str] = []
    if cohort == "CONTROL":
        guardrail_reasons.append(
            "**Holdout Lock (Guardrail #8):** This pin is assigned to the **`CONTROL`** group. "
            "Even if Spike Score hits 100, GeoSurge strictly blocks ad boosts here so we have an unboosted baseline to measure true iROAS."
        )
    else:
        guardrail_reasons.append(
            "**Cohort Check Passed:** Assigned to **`TREATMENT`**, so it is eligible for automated ad boosting."
        )

    if unserviceable:
        guardrail_reasons.append(
            "**Supply Circuit Breaker TRIPPED:** Dark store is flagged **Unserviceable**. Boosting is blocked so we don't pay for ads customers can't fulfill."
        )
    elif util_pct >= 85.0 or eta_min > 35:
        guardrail_reasons.append(
            f"**Supply Circuit Breaker TRIPPED:** Store utilization is **`{util_pct:.1f}%`** (limit `< 85%`) or rider ETA is **`{eta_min} min`** (limit `<= 35 min`)."
        )
    else:
        guardrail_reasons.append(
            f"**Supply Circuit Breaker Clear:** Store utilization is **`{util_pct:.1f}%`** (`< 85%`), "
            f"rider ETA is **`{eta_min} min`** (`<= 35 min`), with **`{hot_15m}` live orders** in the last 15 minutes."
        )

    if state == "BOOST_ACTIVE":
        cap_note = (
            f" (ML wanted `{rec_mult:.2f}x`, capped by rule max `{active_mult:.2f}x`)"
            if rec_mult > active_mult
            else ""
        )
        decision_summary = (
            f"**BOOST ACTIVE at `{active_mult:.2f}x`**{cap_note}. "
            f"GeoSurge sent signed webhooks to ad platforms and switched ad creatives to **`{sku_theme}`**. "
            f"It will hold this boost until Spike Score drops below the rule's reset threshold (to prevent budget flapping)."
        )
    elif state == "COOLDOWN":
        decision_summary = (
            "**IN COOLDOWN.** This pin recently finished a boost and is locked at **`1.00x`** until its cooldown timer expires, "
            "preventing rapid on/off toggling."
        )
    elif cohort == "CONTROL":
        decision_summary = (
            f"**IDLE (Intentionally Suppressed).** Spike Score is `{score:.1f}`, but **`CONTROL`** pins never boost (`1.00x`)."
        )
    elif not supply_ok:
        decision_summary = (
            f"**IDLE (Supply Protected).** Spike Score is `{score:.1f}`, but dark-store capacity/ETA limits prevent boosting."
        )
    elif score >= 75.0:
        decision_summary = (
            f"**IDLE (Ready / Pending Trigger).** Spike Score (`{score:.1f}`) is above typical trigger thresholds—check if a matching rule is enabled, "
            f"in `SHADOW` mode, awaiting `APPROVAL_REQUIRED`, or capped by the daily ₹2,500 budget limit."
        )
    else:
        decision_summary = (
            f"**IDLE (Normal Demand).** Spike Score (`{score:.1f}`) is below trigger threshold, so ad spend remains at baseline **`1.00x`**."
        )

    return {
        "signals_summary": signals_summary,
        "ml_summary": ml_summary,
        "guardrail_reasons": guardrail_reasons,
        "decision_summary": decision_summary,
        "extra_orders": extra_orders,
        "supply_ok": supply_ok,
    }


def explain_webhook_event(item: dict[str, Any]) -> str:
    """Return a plain-English explanation for a single webhook_audit_logs entry."""
    pin = str(item.get("pin_code", ""))
    city = str(item.get("city_id", ""))
    cohort = str(item.get("cohort", ""))
    platform = str(item.get("platform", ""))
    action = str(item.get("action", ""))
    score = float(item.get("spike_score", 0.0))
    mult = float(item.get("applied_multiplier", 1.0))
    sku = str(item.get("sku_theme", ""))
    status = str(item.get("delivery_status", ""))
    req = item.get("request_payload") or {}
    resp = item.get("response_body") or {}

    if action == "BOOST_START":
        return (
            f"**What happened:** `{city}` pin `{pin}` (`{cohort}`) hit Spike Score **`{score:.1f}`**. "
            f"GeoSurge built a **`{platform}`** ad-update payload raising spend to **`{mult:.2f}x`** and switching ads to **`{sku}`**, "
            f"signed it with HMAC-SHA256, and got status **`{status}`** (HTTP `{item.get('http_status')}`)."
        )
    if action == "BOOST_RESET":
        return (
            f"**What happened:** `{city}` pin `{pin}` exited its boost (score dropped below reset threshold, supply constrained, or daily cap hit). "
            f"GeoSurge sent a **`BOOST_RESET`** webhook to **`{platform}`** returning budget to baseline **`1.00x`** and locking the pin into `COOLDOWN`."
        )
    if action == "SUPPRESSED_CONTROL":
        return (
            f"**Why it was blocked (Guardrail #8):** Pin `{pin}` (`{city}`) reached Spike Score **`{score:.1f}`** and matched a boost rule, "
            f"but it belongs to the **`CONTROL`** holdout group. GeoSurge recorded this suppression audit log and sent **zero** outbound webhooks."
        )
    if action == "SUPPRESSED_SUPPLY_CONSTRAINED":
        util = req.get("effective_utilization_pct", "N/A")
        eta = req.get("effective_rider_eta_min", "N/A")
        spill = resp.get("recommended_spillover_pins", [])
        spill_msg = f" Recommended spare nearby Treatment pins: `{', '.join(spill)}`." if spill else ""
        return (
            f"**Why it was blocked (Supply Circuit Breaker):** Pin `{pin}` had utilization **`{util}%`** / rider ETA **`{eta} min`**. "
            f"GeoSurge stopped the ad boost so we don't pay for ads while the dark store is overloaded.{spill_msg}"
        )
    if action == "SUPPRESSED_BUDGET_CAP":
        committed = req.get("committed_spend_inr", "N/A")
        cap = req.get("daily_cap_inr", "2500")
        return (
            f"**Why it was blocked (Daily Budget Cap):** Pin `{pin}` had already spent **`₹{committed}`** today (IST), "
            f"and the next hour would exceed the **`₹{cap}`** daily cap—so the boost was halted."
        )
    if action == "SHADOW_SIMULATED":
        return (
            f"**Dry Run (Shadow Mode):** Pin `{pin}` qualified for a **`{mult:.2f}x`** boost (`{sku}`), "
            f"but the matching rule is in **`SHADOW`** mode—so GeoSurge logged what *would* happen without spending real money."
        )
    if action == "APPROVAL_PENDING":
        return (
            f"**Waiting for Human Sign-Off:** Pin `{pin}` qualified for **`{mult:.2f}x`** (`{sku}`), "
            f"and the rule requires manual approval in View 2 before dispatching to `{platform}`."
        )
    return f"Action `{action}` recorded for `{city}` pin `{pin}` with status `{status}`."


def explain_incrementality(data: dict[str, Any]) -> dict[str, str]:
    """Generate a plain-English executive summary and methodology breakdown for View 4."""
    city = str(data.get("city_id", "ALL"))
    days = int(data.get("window_days", 7) or 7)
    t_gmv = float(data.get("treatment_gmv", 0.0))
    c_gmv = float(data.get("control_gmv", 0.0))
    inc_gmv = float(data.get("incremental_gmv", 0.0))
    inc_spend = float(data.get("incremental_ad_spend", 0.0))
    iroas = float(data.get("iroas", 0.0))
    lift = float(data.get("lift_pct", 0.0))
    t_stat = data.get("t_stat")
    p_val = data.get("p_value")
    is_sig = bool(data.get("is_significant"))
    t_pins = int(data.get("treatment_pin_count", 0) or 0)
    c_pins = int(data.get("control_pin_count", 0) or 0)

    scope_label = "across all 3 metros" if city == "ALL" else f"in **{city}**"
    if t_pins == 0 and c_pins == 0:
        return {
            "level": "info",
            "headline": f"No hourly sales data recorded yet {scope_label} in the last {days} days.",
            "detail": "Run the streaming pipeline or `scripts/simulate_mumbai_monsoon.py --cohort-burst` to populate Treatment vs. Control hourly GMV.",
        }

    if p_val is None or t_stat is None:
        return {
            "level": "info",
            "headline": f"Partial data {scope_label}: Lift is `{lift:+.2f}%`, but statistical significance cannot be computed yet.",
            "detail": f"Currently observing `{t_pins}` Treatment pins and `{c_pins}` Control pins. Welch's t-test requires at least 2 pins with variance in each cohort.",
        }

    if is_sig and lift > 0:
        return {
            "level": "success",
            "headline": (
                f"PROVEN POSITIVE IMPACT {scope_label.upper()}: Boosting ads increased demand by `{lift:+.2f}%` "
                f"and generated `₹{inc_gmv:,.0f}` in incremental sales on `₹{inc_spend:,.0f}` of extra ad spend (`{iroas:.2f}x` iROAS)."
            ),
            "detail": (
                f"Comparing **{t_pins} boosted Treatment pins** (`₹{t_gmv:,.0f}` total GMV) against "
                f"**{c_pins} unboosted Control pins** (`₹{c_gmv:,.0f}` total GMV) over the last **{days} days**: "
                f"Welch's t-test gives **`t = {t_stat:.2f}`** and **`p = {p_val:.6f}`** (`< 0.05`). "
                f"This means there is less than a `{max(p_val * 100, 0.0001):.4f}%` chance this gain happened by coincidence—every extra **₹1** of ad spend returned **₹{iroas:.2f}**."
            ),
        }

    if is_sig and lift <= 0:
        return {
            "level": "warning",
            "headline": f"NEGATIVE LIFT {scope_label.upper()}: Treatment underperformed Control by `{lift:+.2f}%` (p = `{p_val:.4f}`).",
            "detail": "Check if dark-store stockouts, delivery delays, or misconfigured ad themes occurred in Treatment pin codes.",
        }

    return {
        "level": "warning",
        "headline": f"NOT YET STATISTICALLY SIGNIFICANT {scope_label.upper()}: Observed `{lift:+.2f}%` lift (`p = {p_val:.4f} >= 0.05`).",
        "detail": (
            f"While Treatment pins show `{lift:+.2f}%` difference vs. Control (`t = {t_stat:.2f}`), "
            f"the p-value (`{p_val:.4f}`) is above `0.05`, meaning we cannot yet rule out normal day-to-day noise. "
            f"Collect more storm/surge hours across the `{t_pins}` Treatment vs. `{c_pins}` Control pins."
        ),
    }
