"""Unit tests for GeoSurge's 1–30 day strategic planner, unit economics & driver-SKU alignment.

Runnable via `python3 -m unittest tests/test_strategic_planner.py`.
"""

from __future__ import annotations

import unittest
from datetime import UTC, datetime

from shared.product_assortment import (
    PRODUCT_CATALOG,
    score_product_ranges_for_pin,
)
from shared.strategic_planner import (
    ALL_DATA_SOURCES,
    STRATEGIC_DATA_SOURCES,
    build_strategic_plan_for_pin,
)


def _healthy_wms(pin_code: str, city_id: str, now_utc: datetime) -> list[dict]:
    return [
        {
            "pin_code": pin_code,
            "city_id": city_id,
            "sku_id": s.sku_id,
            "sku_name": s.name,
            "sku_category": s.sku_category,
            "sku_subgroup": s.sku_subgroup,
            "variations": list(s.variations),
            "on_hand_qty": 90,
            "reserved_qty": 5,
            "available_qty": 85,
            "days_of_cover": 2.4,
            "hours_to_expiry": 72,
            "margin_pct": s.margin_pct,
            "mrp_inr": s.mrp_inr,
            "stock_status": "HEALTHY",
            "updated_at_utc": now_utc.isoformat(),
            "data_source": "test",
        }
        for s in PRODUCT_CATALOG
    ]


class TestStrategicPlanner(unittest.TestCase):
    def test_twelve_data_sources_registered(self) -> None:
        self.assertEqual(len(STRATEGIC_DATA_SOURCES), 5)
        self.assertEqual(len(ALL_DATA_SOURCES), 12)
        ids = {s["factor_id"] for s in ALL_DATA_SOURCES}
        for required in (
            "forward_weather_calendar",
            "ad_performance_fatigue",
            "unit_economics_ledger",
            "supply_chain_leadtime",
            "crm_audience_competition",
        ):
            self.assertIn(required, ids)

    def test_heat_driver_picks_sun_protection_instead_of_concert_grooming(self) -> None:
        now = datetime(2026, 12, 5, 9, 0, tzinfo=UTC)
        wms = _healthy_wms("122002", "DEL", now)
        scored = score_product_ranges_for_pin(
            pin_code="122002",
            city_id="DEL",
            now_utc=now,
            precip_mm=0.0,
            apparent_temp_c=37.5,
            us_aqi=245.0,
            wms_inventory=wms,
        )
        by_cat = {r["sku_category"]: r for r in scored["recommendations"]}
        pcg = by_cat["PERSONAL_CARE_GROOMING"]
        self.assertEqual(pcg["top_subgroups"][0]["sku_subgroup"], "SUN_HEAT_PROTECTION")
        self.assertIn("SPF 50", pcg["suggested_ad_headline"])
        self.assertNotIn("concert", pcg["suggested_ad_headline"].lower())

    def test_control_cohort_is_strictly_locked_to_zero_live_budget(self) -> None:
        now = datetime(2026, 12, 5, 9, 0, tzinfo=UTC)
        wms = _healthy_wms("400053", "BOM", now)
        scored = score_product_ranges_for_pin(
            pin_code="400053",
            city_id="BOM",
            now_utc=now,
            precip_mm=18.0,
            apparent_temp_c=28.0,
            us_aqi=70.0,
            wms_inventory=wms,
        )
        scored["zone_name"] = "Andheri West"
        scored["cohort"] = "CONTROL"
        scored["wms_inventory_skus"] = wms

        plan = build_strategic_plan_for_pin(pin_eval=scored, now_utc=now)
        brief = plan["ad_brief"]
        self.assertEqual(brief["verdict"], "HOLD_CONTROL_COHORT")
        self.assertEqual(brief["daily_budget_inr"], 0.0)
        self.assertEqual(brief["expected_net_profit_inr"], 0.0)
        self.assertGreater(brief["shadow_recommended_budget_inr"], 0.0)
        self.assertTrue(all(ch["budget_inr"] == 0.0 for ch in brief["channel_mix"]))

    def test_treatment_ad_brief_has_channel_mix_zero_sum_and_30d_calendar(self) -> None:
        now = datetime(2026, 12, 5, 9, 0, tzinfo=UTC)
        wms = _healthy_wms("400050", "BOM", now)
        scored = score_product_ranges_for_pin(
            pin_code="400050",
            city_id="BOM",
            now_utc=now,
            precip_mm=14.5,
            apparent_temp_c=29.0,
            us_aqi=78.0,
            wms_inventory=wms,
        )
        scored["zone_name"] = "Bandra West"
        scored["cohort"] = "TREATMENT"
        scored["wms_inventory_skus"] = wms

        plan = build_strategic_plan_for_pin(pin_eval=scored, now_utc=now)
        brief = plan["ad_brief"]
        self.assertEqual(brief["decision_mode"], "LIVE_REAL_SIGNALS_ONLY")
        self.assertIn(brief["primary_category"], ("RAINWEAR_UMBRELLA", "HOT_FOOD_BEVERAGE"))
        self.assertGreater(brief["real_signal_score"], 50.0)
        self.assertGreater(brief["expected_demand_lift_pct"], 0.0)
        self.assertGreater(brief["recommended_budget_multiplier"], 1.0)
        self.assertGreater(brief["budget_shift_pct"], 0)
        self.assertGreater(brief["stock_buffer_pct"], 0)
        self.assertGreater(len(brief["reallocation_pct_sources"]), 0)
        self.assertIn(brief["verdict"], ("LAUNCH_NOW", "SWAP_CREATIVE_THEN_LAUNCH"))
        self.assertGreater(brief["daily_budget_inr"], 0.0)
        self.assertAlmostEqual(sum(c["share_pct"] for c in brief["channel_mix"]), 100.0, delta=0.5)
        self.assertTrue(brief["bundle_offer"]["title"])
        self.assertGreater(brief["bundle_offer"]["offer_price_inr"], 0.0)
        self.assertGreater(len(brief["zero_sum_reallocation"]), 0)

        # Verify transparent zero-sum budget reconciliation (Base + Shifted = Daily Total)
        self.assertAlmostEqual(
            brief["base_daily_budget_inr"] + brief["reallocated_budget_inr"],
            brief["daily_budget_inr"],
            delta=1.5,
        )
        total_trimmed = sum(r["reallocated_inr"] for r in brief["zero_sum_reallocation"])
        self.assertAlmostEqual(total_trimmed, brief["reallocated_budget_inr"], delta=1.5)

        # Verify 1-line Daily P&L waterfall reconciles cleanly
        pnl = brief["pnl_breakdown"]
        reconciled_profit = (
            pnl["projected_revenue_inr"]
            - pnl["projected_cogs_inr"]
            - pnl["projected_promo_inr"]
            - pnl["projected_rider_inr"]
            - pnl["ad_spend_inr"]
        )
        self.assertAlmostEqual(reconciled_profit, pnl["net_profit_inr"], delta=2.0)
        self.assertAlmostEqual(pnl["net_profit_inr"], brief["expected_net_profit_inr"], delta=2.0)
        self.assertTrue(brief["variant_b_headline"])
        self.assertNotEqual(brief["variant_b_headline"], brief["headline"])

        # Verify supply readiness never contradicts overstock vs stockout warning on the hero category
        primary_supply = next(
            s for s in plan["supply_readiness"] if s["sku_category"] == brief["primary_category"]
        )
        if primary_supply["readiness_status"] in ("STOCKOUT_BLOCKED", "URGENT_PO_REQUIRED"):
            self.assertNotIn("overstock", brief["why_now"].lower())

        # Verify 1-week and 1-month horizons surface forward catalysts (e.g. NYE in Dec 2026)
        week_1 = plan["horizons"]["week_1"]
        month_1 = plan["horizons"]["month_1"]
        self.assertGreaterEqual(len(week_1["items"]), 2)
        self.assertGreaterEqual(len(month_1["items"]), 1)
        all_30d_titles = " ".join(i["title"] for i in month_1["items"])
        self.assertIn("New Year Eve", all_30d_titles)

        # Verify supply readiness computes PO recommendations across all 13 categories
        self.assertEqual(len(plan["supply_readiness"]), 13)
        self.assertEqual(len(plan["economics_and_fatigue"]), 13)
        self.assertGreater(plan["audience_and_competition"]["eligible_push_users"], 0)
        self.assertEqual(len(plan["audience_and_competition"]["competitors"]), 3)


if __name__ == "__main__":
    unittest.main()
