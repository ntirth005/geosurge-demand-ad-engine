"""Unit tests for the 7-factor product assortment engine, API parsers & 13x39 taxonomy.

Runnable via both `pytest tests/test_multi_factor_assortment.py` and stdlib
`python3 -m unittest tests/test_multi_factor_assortment.py`.
"""

from __future__ import annotations

import ast
import unittest
from datetime import datetime, timezone
from pathlib import Path

from shared.pos_adapters import infer_sku_category
from shared.product_assortment import (
    CATALOG_BY_CATEGORY,
    DATA_SOURCE_AVAILABILITY,
    PRODUCT_CATALOG,
    SKU_CATEGORIES,
    SKU_SUBGROUPS,
    compute_sports_signal_for_pin,
    estimate_synthetic_road_traffic,
    generate_synthetic_clickstream_signals,
    generate_synthetic_pos_baskets,
    generate_synthetic_wms_inventory,
    get_curated_sports_matches,
    get_nearby_pois_and_events,
    mine_market_basket_rules,
    parse_cricketdata_matches,
    parse_here_flow_response,
    parse_nager_holidays,
    parse_overpass_pois,
    parse_thesportsdb_events,
    parse_ticketmaster_events,
    parse_tomtom_flow_response,
    score_product_ranges_for_pin,
)


class TestMultiFactorAssortment(unittest.TestCase):
    def test_complete_13_categories_39_subcategories_taxonomy(self) -> None:
        self.assertEqual(len(SKU_CATEGORIES), 13)
        self.assertEqual(len(SKU_SUBGROUPS), 39)
        self.assertEqual(len(PRODUCT_CATALOG), 39)
        for cat in SKU_CATEGORIES:
            self.assertEqual(
                len(CATALOG_BY_CATEGORY[cat]),
                3,
                f"Expected exactly 3 subcategories under {cat}",
            )
        for sku in PRODUCT_CATALOG:
            self.assertGreaterEqual(len(sku.variations), 2)
            self.assertGreater(sku.mrp_inr, 0.0)
            self.assertGreater(sku.margin_pct, 0.0)

        # Verify all 7 data source definitions exist
        factor_ids = {s["factor_id"] for s in DATA_SOURCE_AVAILABILITY}
        self.assertEqual(
            factor_ids,
            {
                "weather_aqi",
                "sports_schedules",
                "road_traffic",
                "wms_inventory",
                "pos_market_basket",
                "app_clickstream",
                "nearby_events_pois",
            },
        )

    def test_pos_adapter_classifies_original_and_new_categories_cleanly(self) -> None:
        self.assertEqual(infer_sku_category(["Cold Coffee"]), "COLD_DRINKS_ICE_CREAM")
        self.assertEqual(infer_sku_category(["Filter Coffee 250g"]), "HOT_FOOD_BEVERAGE")
        self.assertEqual(infer_sku_category(["N95 Air Mask Pack"]), "AIR_CARE_HEALTH")
        self.assertEqual(infer_sku_category(["SPF 50 Gel 100g"]), "PERSONAL_CARE_GROOMING")
        self.assertEqual(infer_sku_category(["Hair Wax"]), "PERSONAL_CARE_GROOMING")
        self.assertEqual(infer_sku_category(["Liquid Vaporizer Refill", "Mosquito"]), "PHARMA_OTC_WELLNESS")
        self.assertEqual(infer_sku_category(["Electric Vaporizer"]), "AIR_CARE_HEALTH")
        self.assertEqual(infer_sku_category(["10,000mAh Power Bank"]), "ELECTRONICS_ACCESSORIES")
        self.assertEqual(infer_sku_category(["Pine Disinfectant 1L"]), "CLEANING_HOUSEHOLD")
        self.assertEqual(infer_sku_category(["Diaper Pants XL"]), "BABY_PET_CARE")
        self.assertEqual(infer_sku_category(["Assorted Mithai 250g", "Ghee Diya Pack"]), "SEASONAL_FESTIVAL_GIFTING")
        self.assertEqual(infer_sku_category(["25g Protein Shake Choc"]), "BREAKFAST_DAIRY_RTE")

    def test_external_api_response_parsers(self) -> None:
        now = datetime(2026, 12, 3, 14, 30, tzinfo=timezone.utc)

        cric = parse_cricketdata_matches(
            {
                "data": [
                    {
                        "id": "m1",
                        "name": "Mumbai Indians vs RCB IPL T20",
                        "venue": "Wankhede Stadium, Mumbai",
                        "dateTimeGMT": "2026-12-03T14:00:00Z",
                        "matchType": "t20",
                    }
                ]
            },
            now_utc=now,
        )
        self.assertEqual(len(cric), 1)
        self.assertEqual(cric[0]["city_id"], "BOM")
        self.assertEqual(cric[0]["venue_pin_code"], "400001")
        self.assertEqual(cric[0]["source"], "live_api:cricketdata")

        tsdb = parse_thesportsdb_events(
            {
                "events": [
                    {
                        "idEvent": "e99",
                        "strSport": "Soccer",
                        "strLeague": "Indian Super League",
                        "strEvent": "Bengaluru FC vs Mumbai City",
                        "strVenue": "Sree Kanteerava Stadium",
                        "strTimestamp": "2026-12-03T14:00:00Z",
                    }
                ]
            },
            now_utc=now,
        )
        self.assertEqual(len(tsdb), 1)
        self.assertEqual(tsdb[0]["sport"], "FOOTBALL")
        self.assertEqual(tsdb[0]["source"], "live_api:thesportsdb")

        tt = parse_tomtom_flow_response(
            "400053",
            "BOM",
            {
                "flowSegmentData": {
                    "currentSpeed": 9,
                    "freeFlowSpeed": 36,
                    "currentTravelTime": 400,
                    "freeFlowTravelTime": 100,
                    "roadClosure": False,
                }
            },
            now_utc=now,
        )
        self.assertEqual(tt["traffic_level"], "GRIDLOCK")
        self.assertEqual(tt["congestion_index"], 0.75)
        self.assertEqual(tt["data_source"], "live_api:tomtom_v4")

        here = parse_here_flow_response(
            "560034",
            "BLR",
            {"results": [{"currentFlow": {"jamFactor": 6.0, "speed": 4.5, "freeFlow": 11.0}}]},
            now_utc=now,
        )
        self.assertEqual(here["traffic_level"], "HEAVY")
        self.assertEqual(here["data_source"], "live_api:here_v7")

        tm = parse_ticketmaster_events(
            {
                "_embedded": {
                    "events": [
                        {
                            "name": "Bandra Sunset Music Festival",
                            "classifications": [{"segment": {"name": "Music"}}],
                            "_embedded": {
                                "venues": [{"location": {"latitude": "19.059", "longitude": "72.829"}}]
                            },
                        }
                    ]
                }
            },
            "BOM",
        )
        self.assertEqual(len(tm), 1)
        self.assertEqual(tm[0]["source"], "live_api:ticketmaster")

        holidays = parse_nager_holidays(
            [{"date": "2026-12-03", "name": "Festival Day", "localName": "Festival Day"}],
            now_utc=now,
        )
        self.assertEqual(len(holidays), 1)
        self.assertEqual(holidays[0]["impact_score"], 0.85)

        pois = parse_overpass_pois(
            {
                "elements": [
                    {
                        "lat": 12.9788,
                        "lon": 77.5996,
                        "tags": {"name": "M. Chinnaswamy Stadium", "leisure": "stadium"},
                    }
                ]
            },
            "BLR",
        )
        self.assertEqual(len(pois), 1)
        self.assertEqual(pois[0]["poi_type"], "STADIUM")

    def test_wms_stockout_strictly_suppresses_category_and_boosts_near_expiry(self) -> None:
        now = datetime(2026, 12, 3, 14, 30, tzinfo=timezone.utc)
        # Force all 3 RAINWEAR_UMBRELLA SKUs to 0 available (OOS)
        # and force HOT_FOOD_BEVERAGE SKU-HFB-02 to overstock near expiry
        overrides = {
            "SKU-RNW-01": {"on_hand_qty": 2, "reserved_qty": 2},
            "SKU-RNW-02": {"on_hand_qty": 0, "reserved_qty": 0},
            "SKU-RNW-03": {"on_hand_qty": 1, "reserved_qty": 1},
            "SKU-HFB-02": {"on_hand_qty": 180, "reserved_qty": 5, "hours_to_expiry": 10},
        }
        wms = generate_synthetic_wms_inventory("400053", "BOM", now, overrides=overrides)
        scored = score_product_ranges_for_pin(
            pin_code="400053",
            city_id="BOM",
            now_utc=now,
            precip_mm=24.0,
            wms_inventory=wms,
        )
        by_cat = {r["sku_category"]: r for r in scored["recommendations"]}
        self.assertEqual(by_cat["RAINWEAR_UMBRELLA"]["wms_gate_status"], "SUPPRESSED_OUT_OF_STOCK")
        self.assertEqual(by_cat["RAINWEAR_UMBRELLA"]["marketing_action"], "SUPPRESS_AD_OOS")
        self.assertEqual(by_cat["RAINWEAR_UMBRELLA"]["composite_score"], 0.0)
        self.assertEqual(by_cat["HOT_FOOD_BEVERAGE"]["wms_gate_status"], "BOOST_OVERSTOCK_NEAR_EXPIRY")
        self.assertGreater(by_cat["HOT_FOOD_BEVERAGE"]["composite_score"], 60.0)

    def test_market_basket_mining_and_context_ranking(self) -> None:
        now_match = datetime(2026, 12, 3, 14, 30, tzinfo=timezone.utc)  # 20:00 IST match prime time
        baskets = generate_synthetic_pos_baskets("400001", now_match, context_tag="SPORTS_MATCH")
        rules = mine_market_basket_rules(baskets)
        self.assertGreater(len(rules), 0)
        self.assertTrue(all(r["lift"] > 1.05 for r in rules))

        # All-healthy WMS so ranking purely reflects signals
        healthy_wms = [
            {
                "pin_code": "400001",
                "city_id": "BOM",
                "sku_id": s.sku_id,
                "sku_name": s.name,
                "sku_category": s.sku_category,
                "sku_subgroup": s.sku_subgroup,
                "variations": list(s.variations),
                "on_hand_qty": 80,
                "reserved_qty": 5,
                "available_qty": 75,
                "days_of_cover": 2.0,
                "hours_to_expiry": 72,
                "margin_pct": s.margin_pct,
                "mrp_inr": s.mrp_inr,
                "stock_status": "HEALTHY",
                "updated_at_utc": now_match.isoformat(),
                "data_source": "test",
            }
            for s in PRODUCT_CATALOG
        ]
        # Scenario A: IPL match night in Mumbai near Wankhede -> SNACKS_PARTY dominates
        sports = compute_sports_signal_for_pin(
            "400001", "BOM", get_curated_sports_matches("BOM", now_match), now_match
        )
        match_scored = score_product_ranges_for_pin(
            pin_code="400001",
            city_id="BOM",
            now_utc=now_match,
            precip_mm=0.0,
            apparent_temp_c=29.0,
            sports_signal=sports,
            wms_inventory=healthy_wms,
        )
        self.assertEqual(match_scored["recommended_primary_range"], "SNACKS_PARTY")
        self.assertEqual(match_scored["taxonomy_summary"]["total_categories"], 13)
        self.assertEqual(match_scored["taxonomy_summary"]["total_subgroups"], 39)

        # Scenario B: Festival holiday -> SEASONAL_FESTIVAL_GIFTING rises into top 2
        nearby_holiday = get_nearby_pois_and_events(
            "400050",
            "BOM",
            now_match,
            live_holidays=[{"holiday_name": "Diwali", "date": "2026-12-03", "days_away": 0, "impact_score": 0.95}],
        )
        fest_scored = score_product_ranges_for_pin(
            pin_code="400050",
            city_id="BOM",
            now_utc=now_match,
            sports_signal={"pin_code": "400050", "city_id": "BOM", "sports_intensity": 0.0, "active_matches": [], "data_source": "test"},
            wms_inventory=healthy_wms,
            nearby_signal=nearby_holiday,
        )
        top_two = [r["sku_category"] for r in fest_scored["recommendations"][:2]]
        self.assertIn("SEASONAL_FESTIVAL_GIFTING", top_two)

        # Scenario C: Morning rush (08:30 IST = 03:00 UTC) -> BREAKFAST_DAIRY_RTE ranks #1
        now_morning = datetime(2026, 12, 3, 3, 0, tzinfo=timezone.utc)
        morning_scored = score_product_ranges_for_pin(
            pin_code="560066",
            city_id="BLR",
            now_utc=now_morning,
            sports_signal={"pin_code": "560066", "city_id": "BLR", "sports_intensity": 0.0, "active_matches": [], "data_source": "test"},
            wms_inventory=healthy_wms,
        )
        self.assertEqual(morning_scored["recommended_primary_range"], "BREAKFAST_DAIRY_RTE")

    def test_guardrail_9_dashboard_has_no_direct_db_or_ml_imports(self) -> None:
        forbidden = {"clickhouse_connect", "psycopg", "psycopg2", "pyspark", "lightgbm", "sqlalchemy"}
        dashboard_dir = Path(__file__).resolve().parent.parent / "dashboard"
        for py_file in dashboard_dir.rglob("*.py"):
            tree = ast.parse(py_file.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        root = alias.name.split(".")[0]
                        self.assertNotIn(root, forbidden, f"Guardrail #9 violation in {py_file}: {root}")
                elif isinstance(node, ast.ImportFrom) and node.module:
                    root = node.module.split(".")[0]
                    self.assertNotIn(root, forbidden, f"Guardrail #9 violation in {py_file}: {root}")


if __name__ == "__main__":
    unittest.main()
