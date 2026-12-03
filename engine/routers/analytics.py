"""Geo-Holdout Treatment vs. Control iROAS & pin-level Welch's t-test (Doc 5 Section 5.3)."""

from __future__ import annotations

import math
from typing import Any

from fastapi import APIRouter, Depends, Query
from scipy import stats
from sqlalchemy.ext.asyncio import AsyncSession

from engine.config import EngineSettings, get_settings
from engine.db.analytics_repo import AnalyticsRepository
from engine.db.postgres import get_db_session
from shared import load_pincodes_by_code

router = APIRouter(prefix="/api/v1/analytics", tags=["Analytics"])


def _safe_float(val: float | None) -> float | None:
    if val is None or math.isnan(val) or math.isinf(val):
        return None
    return float(val)


def compute_incrementality_stats(
    pin_rows: list[dict[str, Any]],
    pincodes_meta: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """Compute baseline-normalized iROAS, lift %, and pin-level Welch's t-test."""
    treatment_means: list[float] = []
    control_means: list[float] = []
    treatment_gmv = 0.0
    control_gmv = 0.0
    treatment_spend = 0.0
    treatment_pins: list[dict[str, Any]] = []

    for row in pin_rows:
        pin = str(row["pin_code"])
        cohort = str(row["cohort"]).upper()
        meta = pincodes_meta.get(pin, {})
        baseline_orders = float(meta.get("baseline_hourly_orders", 150.0))
        aov = float(meta.get("avg_order_value_inr", 420.0))
        hourly_baseline_gmv = max(1.0, baseline_orders * aov)
        observed_hours = max(1, int(row.get("observed_hours") or 1))
        total_gmv = float(row.get("total_gmv_inr") or 0.0)
        total_spend = float(row.get("total_ad_spend_inr") or 0.0)

        r_bar = total_gmv / (observed_hours * hourly_baseline_gmv)
        if cohort == "TREATMENT":
            treatment_means.append(r_bar)
            treatment_gmv += total_gmv
            treatment_spend += total_spend
            treatment_pins.append(
                {
                    "total_gmv": total_gmv,
                    "expected_baseline_capacity": observed_hours * hourly_baseline_gmv,
                }
            )
        elif cohort == "CONTROL":
            control_means.append(r_bar)
            control_gmv += total_gmv

    mean_t = sum(treatment_means) / len(treatment_means) if treatment_means else 0.0
    mean_c = sum(control_means) / len(control_means) if control_means else 0.0
    lift_pct = (
        ((mean_t - mean_c) / max(mean_c, 1e-6)) * 100.0
        if (treatment_means and control_means)
        else 0.0
    )

    incremental_gmv = sum(
        p["total_gmv"] - p["expected_baseline_capacity"] * mean_c for p in treatment_pins
    )
    iroas = incremental_gmv / max(treatment_spend, 1.0) if treatment_pins else 0.0

    t_stat: float | None = None
    p_value: float | None = None
    is_significant = False

    if len(treatment_means) >= 2 and len(control_means) >= 2:
        t_var = sum((x - mean_t) ** 2 for x in treatment_means)
        c_var = sum((x - mean_c) ** 2 for x in control_means)
        if t_var > 0.0 or c_var > 0.0:
            res = stats.ttest_ind(treatment_means, control_means, equal_var=False)
            t_stat = _safe_float(float(res.statistic))
            p_value = _safe_float(float(res.pvalue))
            is_significant = p_value is not None and p_value < 0.05

    return {
        "treatment_gmv": round(treatment_gmv, 2),
        "control_gmv": round(control_gmv, 2),
        "incremental_gmv": round(incremental_gmv, 2),
        "incremental_ad_spend": round(treatment_spend, 2),
        "iroas": round(iroas, 3),
        "lift_pct": round(lift_pct, 2),
        "t_stat": round(t_stat, 4) if t_stat is not None else None,
        "p_value": round(p_value, 6) if p_value is not None else None,
        "is_significant": is_significant,
        "treatment_pin_count": len(treatment_means),
        "control_pin_count": len(control_means),
    }


@router.get("/incrementality")
async def get_geo_holdout_incrementality(
    city_id: str = Query(default="ALL"),
    window_days: int = Query(default=7, ge=1, le=90),
    session: AsyncSession = Depends(get_db_session),
    settings: EngineSettings = Depends(get_settings),
) -> dict[str, Any]:
    """Compute Treatment vs. Control iROAS, normalized lift %, and Welch's t-test."""
    repo = AnalyticsRepository(settings)
    data = await repo.fetch_incrementality_data(
        session, city_id=city_id, window_days=window_days
    )
    pin_rows = data["pin_rows"]
    pincodes_meta = load_pincodes_by_code()

    overall = compute_incrementality_stats(pin_rows, pincodes_meta)

    by_city: list[dict[str, Any]] = []
    cities = sorted({str(r["city_id"]) for r in pin_rows}) or ["BLR", "BOM", "DEL"]
    for cid in cities:
        subset = [r for r in pin_rows if str(r["city_id"]) == cid]
        by_city.append({"city_id": cid, **compute_incrementality_stats(subset, pincodes_meta)})

    series = [
        {
            "hour_utc": (
                item["hour_utc"].isoformat()
                if hasattr(item["hour_utc"], "isoformat")
                else str(item["hour_utc"])
            ),
            "cohort": item["cohort"],
            "gmv_inr": round(float(item["gmv_inr"]), 2),
            "orders": int(item["orders"]),
            "ad_spend_inr": round(float(item["ad_spend_inr"]), 2),
        }
        for item in data["hourly_series"]
    ]

    return {
        "city_id": city_id.upper(),
        "window_days": window_days,
        **overall,
        "by_city": by_city,
        "hourly_series": series,
    }
