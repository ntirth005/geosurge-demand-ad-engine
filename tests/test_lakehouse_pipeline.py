"""Stage 2 unit tests: 11-container Docker fleet, Kafka 13 topics, Iceberg/ClickHouse DDL, and Spark regex streams."""

from __future__ import annotations

import json
import unittest
from datetime import UTC, datetime
from pathlib import Path

from lakehouse.stream_hot_signals_to_clickhouse import (
    LIVE_SIGNALS_COLUMNS,
    SIGNALS_TOPIC_PATTERN as HOT_SIGNALS_PATTERN,
    normalize_signal_row_for_clickhouse,
    rows_to_live_signals_payload,
)
from lakehouse.stream_kafka_to_bronze import SIGNALS_TOPIC_PATTERN as BRONZE_SIGNALS_PATTERN
from shared.signal_envelope import CONNECTOR_REGISTRY, build_signal_envelope

REPO_ROOT = Path(__file__).resolve().parents[1]


class LakehousePipelineStage2Tests(unittest.TestCase):
    def test_kafka_init_declares_all_13_topics(self) -> None:
        script = (REPO_ROOT / "infra/kafka/init_topics.sh").read_text(encoding="utf-8")
        expected_topics = [
            "weather.raw.hourly",
            "events.local.feed",
            "orders.pos.stream",
            "signals.sports.schedule",
            "signals.road.traffic",
            "signals.wms.inventory",
            "signals.app.clickstream",
            "signals.nearby.pois",
            "signals.weather.momentum",
            "signals.disruptions.news",
            "signals.search.trends",
            "signals.market.competition",
            "dlq.ingestion.errors",
        ]
        for topic in expected_topics:
            self.assertIn(topic, script, f"Missing Kafka topic in init_topics.sh: {topic}")

    def test_iceberg_and_clickhouse_ddl_define_unified_signal_tables(self) -> None:
        iceberg_sql = (REPO_ROOT / "infra/iceberg/init_tables.sql").read_text(encoding="utf-8")
        clickhouse_sql = (REPO_ROOT / "infra/clickhouse/01_init_olap.sql").read_text(encoding="utf-8")

        self.assertIn("geosurge_lake.bronze.signal_events_raw", iceberg_sql)
        self.assertIn("PARTITIONED BY (days(event_ts_utc), signal_pillar)", iceberg_sql)

        self.assertIn("geosurge_olap.live_pillar_signals", clickhouse_sql)
        self.assertIn("ReplacingMergeTree(ingested_at_utc)", clickhouse_sql)
        for col in LIVE_SIGNALS_COLUMNS:
            self.assertIn(col, iceberg_sql, f"Missing column {col} in Iceberg DDL")
            self.assertIn(col, clickhouse_sql, f"Missing column {col} in ClickHouse DDL")

    def test_docker_compose_defines_11_isolated_connectors_and_dual_spark_drivers(self) -> None:
        compose = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
        self.assertNotIn("container_name: geosurge-ingestion", compose)
        self.assertIn("x-connector-base: &connector-base", compose)
        self.assertIn("container_name: geosurge-spark-bronze", compose)
        self.assertIn("container_name: geosurge-spark-hot-olap", compose)
        self.assertIn("4040:4040", compose)
        self.assertIn("4041:4040", compose)

        for entry in CONNECTOR_REGISTRY:
            self.assertIn(
                f"container_name: {entry['container_name']}",
                compose,
                f"Missing isolated container in docker-compose.yml: {entry['container_name']}",
            )

        dockerfile = (REPO_ROOT / "ingestion/Dockerfile").read_text(encoding="utf-8")
        self.assertIn("HEALTHCHECK", dockerfile)
        self.assertIn("/tmp/connector.healthy", dockerfile)

    def test_both_spark_streams_use_signals_regex_auto_discovery(self) -> None:
        self.assertEqual(BRONZE_SIGNALS_PATTERN, r"signals\..*")
        self.assertEqual(HOT_SIGNALS_PATTERN, r"signals\..*")

        bronze_src = (REPO_ROOT / "lakehouse/stream_kafka_to_bronze.py").read_text(encoding="utf-8")
        hot_src = (REPO_ROOT / "lakehouse/stream_hot_signals_to_clickhouse.py").read_text(encoding="utf-8")
        self.assertIn('option("subscribePattern"', bronze_src)
        self.assertIn('option("subscribePattern"', hot_src)

    def test_normalize_v1_signal_envelope_and_zero_touch_future_topic(self) -> None:
        now = datetime(2026, 7, 15, 12, 0, tzinfo=UTC)
        future_env = build_signal_envelope(
            connector_name="geosurge-connector-flight-delays",
            kafka_topic="signals.flight.delays",
            signal_pillar="airport_flight_delays",
            event_key="airport_flight_delays:560034:BLR",
            city_id="bengaluru",
            pin_code="560034",
            data_source="aviation_feed",
            source_tag="LIVE_WEB",
            severity_score=0.82,
            numeric_value=55.0,
            numeric_unit="avg_delay_min",
            headline_summary="BLR airport departures delayed 55m due to storm",
            section_deltas={"HOT_FOOD_BEVERAGE": 14.0, "GROCERY_ESSENTIALS": 7.5},
            half_life_minutes=90,
            ttl_minutes=240,
            event_ts_utc=now,
        )
        raw_json = json.dumps(future_env.to_dict())
        row = normalize_signal_row_for_clickhouse("signals.flight.delays", raw_json, ingested_at_utc=now)
        self.assertIsNotNone(row)
        assert row is not None
        self.assertEqual(len(row), len(LIVE_SIGNALS_COLUMNS))

        row_map = dict(zip(LIVE_SIGNALS_COLUMNS, row))
        self.assertEqual(row_map["schema_version"], "1.0")
        self.assertEqual(row_map["kafka_topic"], "signals.flight.delays")
        self.assertEqual(row_map["signal_pillar"], "airport_flight_delays")
        self.assertEqual(row_map["connector_name"], "geosurge-connector-flight-delays")
        self.assertEqual(row_map["source_tag"], "LIVE_WEB")
        self.assertEqual(row_map["half_life_minutes"], 90)
        self.assertEqual(json.loads(row_map["section_deltas_json"])["HOT_FOOD_BEVERAGE"], 14.0)

    def test_normalize_legacy_signal_payloads_and_reject_malformed_json(self) -> None:
        now = datetime(2026, 7, 15, 12, 0, tzinfo=UTC)
        legacy_rows = [
            {
                "kafka_topic": "signals.road.traffic",
                "raw_json": json.dumps(
                    {
                        "event_id": "trf-1",
                        "event_ts_utc": "2026-07-15T11:55:00+00:00",
                        "city_id": "bengaluru",
                        "pin_code": "560034",
                        "congestion_ratio": 0.85,
                    }
                ),
            },
            {
                "kafka_topic": "signals.wms.inventory",
                "raw_json": json.dumps(
                    {
                        "event_id": "wms-1",
                        "city_id": "bengaluru",
                        "pin_code": "560034",
                        "sku_category": "COLD_DRINKS_ICE_CREAM",
                        "in_stock_pct": 12.0,
                    }
                ),
            },
            {
                "kafka_topic": "signals.sports.schedule",
                "raw_json": "{not valid json",
            },
        ]
        payload = rows_to_live_signals_payload(legacy_rows, ingested_at_utc=now)
        self.assertEqual(len(payload), 2)

        trf_map = dict(zip(LIVE_SIGNALS_COLUMNS, payload[0]))
        self.assertEqual(trf_map["connector_name"], "geosurge-connector-traffic")
        self.assertEqual(trf_map["signal_pillar"], "supply_circuit_breaker")
        self.assertAlmostEqual(trf_map["severity_score"], 0.85, places=2)

        wms_map = dict(zip(LIVE_SIGNALS_COLUMNS, payload[1]))
        self.assertEqual(wms_map["connector_name"], "geosurge-connector-wms")
        self.assertEqual(json.loads(wms_map["section_deltas_json"])["COLD_DRINKS_ICE_CREAM"], -100.0)


if __name__ == "__main__":
    unittest.main()
