"""Stage 3 unit & HTTP integration tests for 7-pillar scoring, live refresh, and real-time simulation APIs."""

from __future__ import annotations

import json
import os
import threading
import unittest
from datetime import UTC, datetime
from http.server import ThreadingHTTPServer
from urllib.request import Request, urlopen

from scripts.preview_server import GeoSurgePreviewHandler
from shared.seven_pillar_runtime import (
    clear_seven_pillar_caches,
    envelopes_from_clickhouse_rows,
    evaluate_seven_pillar_for_pin,
    inject_simulated_signal,
    refresh_live_web_signals,
    reset_simulated_signals,
)


class SevenPillarRuntimeTests(unittest.TestCase):
    def setUp(self) -> None:
        clear_seven_pillar_caches()

    def tearDown(self) -> None:
        clear_seven_pillar_caches()

    def test_baseline_seven_pillar_evaluation_structure(self) -> None:
        now = datetime(2026, 7, 15, 13, 30, tzinfo=UTC)
        res = evaluate_seven_pillar_for_pin(pin_code="560034", now_utc=now, allow_live_network=False)

        self.assertEqual(res["pin_code"], "560034")
        self.assertEqual(res["city_id"], "BLR")
        self.assertEqual(res["connector_count"], 11)
        self.assertEqual(len(res["connector_registry"]), 11)
        self.assertGreaterEqual(len(res["pillar_waterfall"]), 7)
        self.assertEqual(res["pipeline_mode"], "live_web_collectors_direct")
        self.assertFalse(res["conclusion_diff"]["has_active_overrides"])
        self.assertFalse(res["conclusion_diff"]["winner_changed"])
        self.assertGreater(len(res["stream_events"]), 0)

    def test_signal_injection_shifts_conclusion_and_stock_veto_flips_winner(self) -> None:
        now = datetime(2026, 7, 15, 13, 30, tzinfo=UTC)
        baseline = evaluate_seven_pillar_for_pin(pin_code="560034", now_utc=now, allow_live_network=False)
        initial_winner = baseline["winner_section"]

        # Inject dengue/flu civic advisory -> should boost PHARMA_OTC_WELLNESS strongly
        inject_simulated_signal(pin_code="560034", preset_id="dengue_flu_rss", now_utc=now)
        after_dengue = evaluate_seven_pillar_for_pin(pin_code="560034", now_utc=now, allow_live_network=False)
        self.assertTrue(after_dengue["conclusion_diff"]["has_active_overrides"])
        self.assertIn("Dengue / Flu Health Alert", after_dengue["active_overrides"])
        self.assertEqual(after_dengue["conclusion_diff"]["baseline_winner_section"], initial_winner)

        # Now drop stock cover < 15% on whatever section is currently winning -> MUST veto & flip winner
        current_winner = after_dengue["winner_section"]
        inject_simulated_signal(
            pin_code="560034",
            preset_id="stock_drop_veto",
            target_section=current_winner,
            now_utc=now,
        )
        after_veto = evaluate_seven_pillar_for_pin(pin_code="560034", now_utc=now, allow_live_network=False)
        self.assertTrue(after_veto["circuit_breaker_triggered"])
        self.assertIn(current_winner, after_veto["vetoed_sections"])
        self.assertNotEqual(after_veto["winner_section"], current_winner)

        # Reset restores baseline cleanly
        reset_simulated_signals("560034")
        after_reset = evaluate_seven_pillar_for_pin(pin_code="560034", now_utc=now, allow_live_network=False)
        self.assertEqual(after_reset["winner_section"], initial_winner)
        self.assertFalse(after_reset["conclusion_diff"]["has_active_overrides"])

    def test_zero_touch_future_pillar_auto_discovers_into_waterfall(self) -> None:
        now = datetime(2026, 7, 15, 13, 30, tzinfo=UTC)
        inject_simulated_signal(pin_code="400050", preset_id="custom_future_pillar", now_utc=now)
        res = evaluate_seven_pillar_for_pin(pin_code="400050", now_utc=now, allow_live_network=False)
        discovered = [w for w in res["pillar_waterfall"] if w["is_auto_discovered"]]
        self.assertEqual(len(discovered), 1)
        self.assertEqual(discovered[0]["pillar_id"], "airport_flight_delays")
        self.assertEqual(discovered[0]["kafka_topic"], "signals.flight.delays")
        self.assertEqual(discovered[0]["connector_name"], "geosurge-connector-flight-delays")

    def test_clickhouse_rows_adapter_sets_docker_clickhouse_live_mode(self) -> None:
        now = datetime(2026, 7, 15, 13, 30, tzinfo=UTC)
        ch_rows = [
            {
                "schema_version": "1.0",
                "event_id": "ch-evt-1",
                "event_ts_utc": now.isoformat(),
                "ingested_at_utc": now.isoformat(),
                "half_life_minutes": 120,
                "connector_name": "geosurge-connector-weather",
                "kafka_topic": "signals.weather.momentum",
                "signal_pillar": "weather_momentum",
                "event_key": "ch_rain_front",
                "city_id": "BOM",
                "pin_code": "400050",
                "data_source": "open-meteo:live",
                "source_tag": "LIVE_WEB",
                "severity_score": 0.91,
                "numeric_value": 24.5,
                "numeric_unit": "mm_3h",
                "headline_summary": "ClickHouse live rain front 24.5mm",
                "section_deltas_json": json.dumps({"RAINWEAR_UMBRELLA": 42.0, "HOT_FOOD_BEVERAGE": 24.0}),
                "confidence": 0.94,
                "raw_json": "{}",
            }
        ]
        envelopes = envelopes_from_clickhouse_rows(ch_rows)
        self.assertEqual(len(envelopes), 1)
        res = evaluate_seven_pillar_for_pin(
            pin_code="400050",
            now_utc=now,
            clickhouse_envelopes=envelopes,
            allow_live_network=False,
        )
        self.assertEqual(res["pipeline_mode"], "docker_clickhouse_live")
        self.assertIn(res["winner_section"], ("RAINWEAR_UMBRELLA", "HOT_FOOD_BEVERAGE"))
        wx_pillar = next(p for p in res["pillar_waterfall"] if p["pillar_id"] == "weather_momentum")
        self.assertIn("ClickHouse live rain front 24.5mm", wx_pillar["headline_summary"])

    def test_refresh_live_web_signals_summary(self) -> None:
        now = datetime(2026, 7, 15, 13, 30, tzinfo=UTC)
        envelopes, meta = refresh_live_web_signals(allow_live_network=False, now_utc=now)
        self.assertGreater(len(envelopes), 0)
        self.assertEqual(meta["total_envelopes"], len(envelopes))
        self.assertIn("CAUSAL_SYNTHETIC", meta["source_tag_counts"])


class PreviewServerStage3HttpTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls._prev_disable = os.environ.get("GEOSURGE_DISABLE_LIVE_WEB")
        os.environ["GEOSURGE_DISABLE_LIVE_WEB"] = "1"
        clear_seven_pillar_caches()
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), GeoSurgePreviewHandler)
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.shutdown()
        cls.server.server_close()
        clear_seven_pillar_caches()
        if cls._prev_disable is None:
            os.environ.pop("GEOSURGE_DISABLE_LIVE_WEB", None)
        else:
            os.environ["GEOSURGE_DISABLE_LIVE_WEB"] = cls._prev_disable

    def _get_json(self, path: str) -> dict:
        with urlopen(f"http://127.0.0.1:{self.port}{path}", timeout=5) as resp:
            self.assertEqual(resp.status, 200)
            return json.loads(resp.read().decode("utf-8"))

    def _post_json(self, path: str, body: dict) -> dict:
        req = Request(
            f"http://127.0.0.1:{self.port}{path}",
            data=json.dumps(body).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urlopen(req, timeout=5) as resp:
            self.assertEqual(resp.status, 200)
            return json.loads(resp.read().decode("utf-8"))

    def test_http_seven_pillar_connectors_refresh_and_simulate_cycle(self) -> None:
        connectors = self._get_json("/api/v1/assortment/connectors")
        self.assertEqual(connectors["connector_count"], 11)
        self.assertGreaterEqual(len(connectors["simulation_presets"]), 6)

        initial = self._get_json("/api/v1/assortment/seven-pillar/560034")
        self.assertEqual(initial["pin_code"], "560034")
        self.assertGreaterEqual(len(initial["pillar_waterfall"]), 7)

        refreshed = self._post_json("/api/v1/assortment/refresh-live-signals", {"pin_code": "560034"})
        self.assertEqual(refreshed["status"], "refreshed")
        self.assertIn("seven_pillar", refreshed)

        sim_rain = self._post_json(
            "/api/v1/assortment/simulate-signal",
            {"pin_code": "560034", "preset_id": "heavy_rain_3h"},
        )
        self.assertEqual(sim_rain["status"], "injected")
        self.assertTrue(sim_rain["seven_pillar"]["conclusion_diff"]["has_active_overrides"])

        sim_veto = self._post_json(
            "/api/v1/assortment/simulate-signal",
            {"pin_code": "560034", "preset_id": "stock_drop_veto"},
        )
        self.assertTrue(sim_veto["seven_pillar"]["circuit_breaker_triggered"])

        sim_reset = self._post_json(
            "/api/v1/assortment/simulate-signal",
            {"pin_code": "560034", "reset": True},
        )
        self.assertEqual(sim_reset["status"], "reset")
        self.assertFalse(sim_reset["seven_pillar"]["conclusion_diff"]["has_active_overrides"])

        sources = self._get_json("/api/v1/assortment/data-sources")
        self.assertEqual(len(sources), 12)
        self.assertIn("connector_container", sources[0])


if __name__ == "__main__":
    unittest.main()
