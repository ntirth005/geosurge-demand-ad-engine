"""Stage 1 Unit Tests: SignalEnvelope v1.0, BaseSignalConnector SDK, Live Collectors & Dynamic Scorer."""

from __future__ import annotations

import json
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from ingestion.base_connector import BaseSignalConnector
from ingestion.connector_main import CONNECTOR_MODULES, resolve_connector_module
from shared import load_pincodes_raw
from shared.live_signal_collectors import (
    BoundedSeenCache,
    collect_civic_news_signals,
    collect_market_competition_signals,
    collect_search_trends_signals,
    extract_weather_momentum_from_open_meteo,
    parse_google_news_rss,
    parse_google_trends_rss,
)
from shared.signal_envelope import (
    CONNECTOR_REGISTRY,
    SIGNAL_SCHEMA_VERSION,
    SignalEnvelope,
    build_calendar_archetype_envelope,
    build_counterfactual_ml_envelope,
    build_signal_envelope,
    build_supply_circuit_breaker_envelope,
    compute_decay_factor,
    score_seven_pillar_signals,
    validate_signal_envelope,
)


class _StubPublisher:
    def __init__(self) -> None:
        self.published: list[tuple[str, str, dict[str, Any]]] = []
        self.dlq: list[tuple[str, str, str, Any]] = []
        self.flushed = 0

    def publish_json(self, topic: str, key: str, payload: dict[str, Any]) -> None:
        self.published.append((topic, key, payload))

    def publish_dlq(self, source_topic: str, producer_service: str, error: Any, raw_payload: Any) -> None:
        self.dlq.append((source_topic, producer_service, str(error), raw_payload))

    def flush(self, timeout: float = 10.0) -> int:
        self.flushed += 1
        return 0


class _DummyConnector(BaseSignalConnector):
    connector_name = "geosurge-connector-dummy"
    target_topic = "signals.dummy.test"

    def __init__(self, items: list[Any], **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self._items = items

    def fetch_and_transform(self, now_utc: datetime) -> list[SignalEnvelope]:
        return self._items  # type: ignore[return-value]


class SignalPipelineStage1Tests(unittest.TestCase):
    def test_connector_registry_and_dispatcher_cover_all_11_connectors(self) -> None:
        import ast

        self.assertEqual(len(CONNECTOR_REGISTRY), 11)
        registry_ids = {c["connector_id"] for c in CONNECTOR_REGISTRY}
        self.assertEqual(registry_ids, set(CONNECTOR_MODULES.keys()))

        repo_root = Path(__file__).resolve().parent.parent
        for cid, mod_path in CONNECTOR_MODULES.items():
            py_file = repo_root / Path(*mod_path.split(".")).with_suffix(".py")
            self.assertTrue(py_file.exists(), f"Missing connector module file for {cid}: {py_file}")
            tree = ast.parse(py_file.read_text(encoding="utf-8"))
            fn_names = {node.name for node in ast.walk(tree) if isinstance(node, ast.FunctionDef)}
            self.assertIn("run_forever", fn_names, f"{cid} missing run_forever()")

        for stdlib_cid in ("civic-news", "search-trends", "market-pulse"):
            mod = resolve_connector_module(stdlib_cid)
            self.assertTrue(callable(getattr(mod, "run_forever", None)))

    def test_envelope_validation_and_exponential_time_decay(self) -> None:
        now = datetime(2026, 7, 15, 12, 0, tzinfo=UTC)
        env = build_signal_envelope(
            connector_name="geosurge-connector-civic-news",
            kafka_topic="signals.disruptions.news",
            signal_pillar="civic_disruption",
            event_key="power_cut",
            city_id="BLR",
            pin_code="CITY_WIDE",
            data_source="google_news_rss",
            source_tag="LIVE_WEB",
            severity_score=0.9,
            numeric_value=2.0,
            numeric_unit="articles_36h",
            headline_summary="BESCOM feeder outage in Koramangala",
            section_deltas={"ELECTRONICS_ACCESSORIES": 24.0},
            half_life_minutes=60,
            ttl_minutes=180,
            event_ts_utc=now,
            ingested_at_utc=now,
        )
        self.assertEqual(env.schema_version, SIGNAL_SCHEMA_VERSION)
        validate_signal_envelope(env)

        # At t=0 -> decay=1.0; at t=60m (1 half-life) -> decay=0.5; at t=181m (past expiry) -> decay=0.0
        f0, _ = compute_decay_factor(
            event_ts_utc=env.event_ts_utc, half_life_minutes=60, expires_at_utc=env.expires_at_utc, now_utc=now
        )
        f60, age60 = compute_decay_factor(
            event_ts_utc=env.event_ts_utc,
            half_life_minutes=60,
            expires_at_utc=env.expires_at_utc,
            now_utc=now + timedelta(minutes=60),
        )
        f_exp, _ = compute_decay_factor(
            event_ts_utc=env.event_ts_utc,
            half_life_minutes=60,
            expires_at_utc=env.expires_at_utc,
            now_utc=now + timedelta(minutes=181),
        )
        self.assertEqual(f0, 1.0)
        self.assertAlmostEqual(f60, 0.5, places=3)
        self.assertEqual(age60, 60.0)
        self.assertEqual(f_exp, 0.0)

    def test_base_connector_publishes_valid_routes_invalid_to_dlq_and_writes_heartbeat(self) -> None:
        now = datetime(2026, 7, 15, 12, 0, tzinfo=UTC)
        valid_env = build_signal_envelope(
            connector_name="geosurge-connector-dummy",
            kafka_topic="signals.dummy.test",
            signal_pillar="dummy_test",
            event_key="k1",
            city_id="BOM",
            pin_code="400050",
            data_source="unit_test",
            source_tag="LIVE_WEB",
            severity_score=0.7,
            numeric_value=10.0,
            numeric_unit="units",
            headline_summary="Valid signal event",
            section_deltas={"SNACKS_PARTY": 12.0},
            event_ts_utc=now,
            ingested_at_utc=now,
        )
        bad_env = SignalEnvelope(**{**valid_env.to_dict(), "source_tag": "INVALID_TAG"})

        pub = _StubPublisher()
        with tempfile.TemporaryDirectory() as tmpdir:
            hb_file = Path(tmpdir) / "connector.healthy"
            connector = _DummyConnector([valid_env, bad_env], publisher=pub, heartbeat_path=hb_file)
            stats = connector.run_cycle(now_utc=now)
            self.assertEqual(stats["published"], 1)
            self.assertEqual(stats["dlq"], 1)
            self.assertEqual(pub.published[0][0], "signals.dummy.test")
            self.assertEqual(pub.published[0][1], "400050")
            self.assertEqual(pub.dlq[0][1], "geosurge-connector-dummy")
            self.assertTrue(hb_file.exists())
            self.assertIn("healthy", hb_file.read_text(encoding="utf-8"))

    def test_open_meteo_6h_forecast_and_7d_anomaly_extraction(self) -> None:
        now = datetime(2026, 7, 15, 12, 0, tzinfo=UTC)
        # Build 8 days of hourly slots (7 past days + 1 future day)
        start = now - timedelta(days=7)
        times = [(start + timedelta(hours=h)).strftime("%Y-%m-%dT%H:00") for h in range(8 * 24)]
        cur_idx = 7 * 24
        precips = [0.0] * len(times)
        # Heavy incoming storm in next 3 hours: 5mm + 6mm + 4mm = 15mm
        precips[cur_idx + 1] = 5.0
        precips[cur_idx + 2] = 6.0
        precips[cur_idx + 3] = 4.0
        app_temps = [28.0] * len(times)

        pins = [{"pin_code": "400050", "city_id": "BOM", "lat": 19.06, "lon": 72.83}]
        wx_payload = [
            {
                "current": {"precipitation": 1.0, "apparent_temperature": 29.0, "temperature_2m": 28.0},
                "hourly": {"time": times, "precipitation": precips, "apparent_temperature": app_temps},
            }
        ]
        aqi_payload = [{"current": {"us_aqi": 72}}]
        envelopes = extract_weather_momentum_from_open_meteo(pins, wx_payload, aqi_payload, now_utc=now)
        self.assertEqual(len(envelopes), 1)
        env = envelopes[0]
        self.assertEqual(env.source_tag, "LIVE_WEB")
        self.assertEqual(env.kafka_topic, "signals.weather.momentum")
        raw = json.loads(env.raw_json)
        self.assertAlmostEqual(raw["rain_next_3h_mm"], 15.0, places=1)
        deltas = env.parsed_section_deltas()
        self.assertIn("RAINWEAR_UMBRELLA", deltas)
        self.assertIn("HOT_FOOD_BEVERAGE", deltas)

    def test_google_news_rss_xml_nlp_and_lru_dedup(self) -> None:
        now = datetime(2026, 7, 15, 12, 0, tzinfo=UTC)
        rss_xml = """<?xml version="1.0" encoding="UTF-8"?>
        <rss version="2.0"><channel>
          <item>
            <title>BESCOM announces 4-hour power cut across Koramangala and HSR Layout</title>
            <pubDate>Wed, 15 Jul 2026 10:30:00 GMT</pubDate>
            <source>Deccan Herald</source>
          </item>
          <item>
            <title>Dengue cases rise in Bengaluru East civic wards amid showers</title>
            <pubDate>Wed, 15 Jul 2026 09:00:00 GMT</pubDate>
            <source>The Hindu</source>
          </item>
        </channel></rss>"""
        cache = BoundedSeenCache(max_size=100)
        first = parse_google_news_rss(rss_xml, city_id="BLR", now_utc=now, seen_cache=cache)
        self.assertEqual(len(first), 2)
        keys = {e.event_key for e in first}
        self.assertEqual(keys, {"power_cut", "health_flu_dengue"})
        self.assertTrue(all(e.source_tag == "LIVE_WEB" for e in first))

        # Second parse of identical RSS must produce 0 duplicates due to LRU cache
        second = parse_google_news_rss(rss_xml, city_id="BLR", now_utc=now, seen_cache=cache)
        self.assertEqual(len(second), 0)

    def test_google_trends_rss_taxonomy_mapping(self) -> None:
        now = datetime(2026, 7, 15, 12, 0, tzinfo=UTC)
        trends_xml = """<?xml version="1.0" encoding="UTF-8"?>
        <rss version="2.0" xmlns:ht="https://trends.google.com/trending/rss"><channel>
          <item>
            <title>RCB vs MI IPL Match Live</title>
            <ht:approx_traffic>200K+</ht:approx_traffic>
          </item>
        </channel></rss>"""
        events = parse_google_trends_rss(trends_xml, now_utc=now)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].source_tag, "LIVE_WEB")
        self.assertEqual(events[0].numeric_value, 200000.0)
        self.assertIn("SNACKS_PARTY", events[0].parsed_section_deltas())

    def test_offline_fallbacks_are_honestly_tagged_causal_synthetic(self) -> None:
        now = datetime(2026, 7, 15, 12, 0, tzinfo=UTC)
        news_fb = collect_civic_news_signals(["BLR"], now_utc=now, allow_live_network=False)
        trends_fb = collect_search_trends_signals(now_utc=now, allow_live_network=False)
        market = collect_market_competition_signals(load_pincodes_raw()[:2], now_utc=now)
        self.assertTrue(all(e.source_tag == "CAUSAL_SYNTHETIC" for e in news_fb + trends_fb + market))

    def test_dynamic_7_pillar_scorer_handles_circuit_breaker_veto_and_auto_discovered_future_pillar(self) -> None:
        now = datetime(2026, 7, 15, 14, 0, tzinfo=UTC)
        envelopes = [
            build_calendar_archetype_envelope(pin_code="560034", city_id="BLR", zone_name="Koramangala", now_utc=now),
            build_counterfactual_ml_envelope(
                pin_code="560034",
                city_id="BLR",
                spike_score=78.0,
                exogenous_lift_pct=34.0,
                primary_category_hint="ELECTRONICS_ACCESSORIES",
                primary_driver="BESCOM outage",
                now_utc=now,
            ),
            # Simulate a brand-new FUTURE custom Source #12 (`signals.flight.delays`) with ZERO scorer code edits!
            build_signal_envelope(
                connector_name="geosurge-connector-flight-delays",
                kafka_topic="signals.flight.delays",
                signal_pillar="flight_delays",
                event_key="blr_airport_fog",
                city_id="BLR",
                pin_code="CITY_WIDE",
                data_source="aviationstack_live",
                source_tag="LIVE_WEB",
                severity_score=0.92,
                numeric_value=45.0,
                numeric_unit="delayed_flights",
                headline_summary="45 BLR flights delayed by fog — surge in travel snacks & power banks",
                section_deltas={"ELECTRONICS_ACCESSORIES": 30.0, "SNACKS_PARTY": 15.0},
                half_life_minutes=120,
                event_ts_utc=now,
                ingested_at_utc=now,
            ),
            # Supply circuit breaker vetoes ELECTRONICS_ACCESSORIES (<20% stock cover)
            build_supply_circuit_breaker_envelope(
                pin_code="560034",
                city_id="BLR",
                stock_cover_pct_by_section={"ELECTRONICS_ACCESSORIES": 12.0, "SNACKS_PARTY": 88.0},
                dark_store_eta_min=16.0,
                now_utc=now,
            ),
        ]

        scored = score_seven_pillar_signals(pin_code="560034", city_id="BLR", envelopes=envelopes, now_utc=now)
        # Circuit breaker must veto ELECTRONICS_ACCESSORIES and promote a fulfillable section (SNACKS_PARTY)
        self.assertTrue(scored["circuit_breaker_triggered"])
        self.assertIn("ELECTRONICS_ACCESSORIES", scored["vetoed_sections"])
        self.assertNotEqual(scored["winner_section"], "ELECTRONICS_ACCESSORIES")
        # Future custom pillar `flight_delays` must auto-appear in pillar_waterfall with is_auto_discovered=True!
        auto_pillars = [w for w in scored["pillar_waterfall"] if w["pillar_id"] == "flight_delays"]
        self.assertEqual(len(auto_pillars), 1)
        self.assertTrue(auto_pillars[0]["is_auto_discovered"])


if __name__ == "__main__":
    unittest.main()
