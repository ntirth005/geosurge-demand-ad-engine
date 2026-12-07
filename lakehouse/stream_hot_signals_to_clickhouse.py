"""Job 2b: Unified Hot-Path ClickHouse OLAP Runner (`geosurge-spark-hot-olap`).

Runs BOTH low-latency serving streams inside one dedicated PySpark 4.1.4 JVM driver:
  1. `orders.pos.stream` -> `geosurge_olap.hot_orders_minute` (5s trigger, 1-min watermark)
  2. `signals.*` (regex `subscribePattern = "signals\\..*"`) -> `geosurge_olap.live_pillar_signals`
     (10s trigger, `ReplacingMergeTree(ingested_at_utc)`)

Because Query 2 uses Kafka regex auto-discovery (`signals\\..*`) and normalizes both
v1.0 `SignalEnvelope` records and legacy `signals.*` operational payloads, any future
connector emitting `SignalEnvelope` v1.0 to a new `signals.<domain>` topic flows into
ClickHouse automatically with zero PySpark or DDL changes.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import signal
import sys
import time
from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from typing import Any

logger = logging.getLogger("geosurge.lakehouse.hot_signals_clickhouse")

SIGNALS_TOPIC_PATTERN = r"signals\..*"
SIGNALS_PROCESSING_TIME = "10 seconds"

LIVE_SIGNALS_COLUMNS = [
    "schema_version",
    "event_id",
    "event_ts_utc",
    "ingested_at_utc",
    "expires_at_utc",
    "half_life_minutes",
    "connector_name",
    "kafka_topic",
    "signal_pillar",
    "event_key",
    "city_id",
    "pin_code",
    "data_source",
    "source_tag",
    "severity_score",
    "numeric_value",
    "numeric_unit",
    "headline_summary",
    "affected_sections_json",
    "section_deltas_json",
    "confidence",
    "raw_json",
]

LEGACY_TOPIC_DEFAULTS: dict[str, dict[str, Any]] = {
    "signals.sports.schedule": {
        "signal_pillar": "calendar_archetype",
        "connector_name": "geosurge-connector-sports",
        "source_tag": "LIVE_WEB",
        "half_life_minutes": 180,
        "ttl_minutes": 720,
        "numeric_unit": "match_intensity",
    },
    "signals.road.traffic": {
        "signal_pillar": "supply_circuit_breaker",
        "connector_name": "geosurge-connector-traffic",
        "source_tag": "LIVE_WEB",
        "half_life_minutes": 30,
        "ttl_minutes": 120,
        "numeric_unit": "congestion_ratio",
    },
    "signals.wms.inventory": {
        "signal_pillar": "supply_circuit_breaker",
        "connector_name": "geosurge-connector-wms",
        "source_tag": "LIVE_DOCKER_OPS",
        "half_life_minutes": 25,
        "ttl_minutes": 90,
        "numeric_unit": "stock_pct",
    },
    "signals.app.clickstream": {
        "signal_pillar": "search_trends",
        "connector_name": "geosurge-connector-clickstream",
        "source_tag": "LIVE_DOCKER_OPS",
        "half_life_minutes": 25,
        "ttl_minutes": 120,
        "numeric_unit": "intent_velocity",
    },
    "signals.nearby.pois": {
        "signal_pillar": "calendar_archetype",
        "connector_name": "geosurge-connector-pois",
        "source_tag": "LIVE_WEB",
        "half_life_minutes": 1440,
        "ttl_minutes": 2880,
        "numeric_unit": "poi_count",
    },
}


def _parse_iso_utc(raw: Any, fallback: datetime) -> datetime:
    if isinstance(raw, datetime):
        return raw.astimezone(UTC) if raw.tzinfo else raw.replace(tzinfo=UTC)
    if not raw or not isinstance(raw, str):
        return fallback
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
        return dt.astimezone(UTC) if dt.tzinfo else dt.replace(tzinfo=UTC)
    except ValueError:
        return fallback


def _as_json_string(value: Any, default_str: str) -> str:
    if value is None:
        return default_str
    if isinstance(value, str):
        return value
    try:
        return json.dumps(value, separators=(",", ":"), sort_keys=True)
    except (TypeError, ValueError):
        return default_str


def _derive_legacy_fields(kafka_topic: str, data: dict[str, Any]) -> dict[str, Any]:
    """Extract normalized headline, severity, and section deltas from legacy `signals.*` payloads."""
    topic_meta = LEGACY_TOPIC_DEFAULTS.get(kafka_topic, {})
    derived_pillar = kafka_topic.removeprefix("signals.").replace(".", "_")
    pillar = str(data.get("signal_pillar") or topic_meta.get("signal_pillar") or derived_pillar)
    connector_name = str(
        data.get("connector_name")
        or topic_meta.get("connector_name")
        or f"geosurge-connector-{derived_pillar.replace('_', '-')}"
    )
    source_tag = str(data.get("source_tag") or topic_meta.get("source_tag") or "LIVE_DOCKER_OPS")
    half_life = int(data.get("half_life_minutes") or topic_meta.get("half_life_minutes") or 60)
    ttl_minutes = int(topic_meta.get("ttl_minutes") or max(180, half_life * 4))

    severity = data.get("severity_score")
    numeric_value = data.get("numeric_value")
    numeric_unit = str(data.get("numeric_unit") or topic_meta.get("numeric_unit") or "score")
    headline = str(data.get("headline_summary") or "")
    section_deltas: dict[str, float] = {}

    if kafka_topic == "signals.road.traffic":
        congestion = float(data.get("congestion_ratio", data.get("congestion_index", 0.35)) or 0.35)
        severity = float(severity) if severity is not None else min(1.0, max(0.0, congestion))
        numeric_value = float(numeric_value) if numeric_value is not None else round(congestion, 3)
        headline = headline or f"Road congestion ratio {congestion:.2f} around pin {data.get('pin_code', 'CITY_WIDE')}"
        if congestion >= 0.7:
            section_deltas = {"HOT_FOOD_BEVERAGE": 8.0, "GROCERY_ESSENTIALS": 5.0}
    elif kafka_topic == "signals.sports.schedule":
        intensity = float(data.get("intensity_score", 0.75) or 0.75)
        severity = float(severity) if severity is not None else min(1.0, max(0.0, intensity))
        numeric_value = float(numeric_value) if numeric_value is not None else round(intensity, 3)
        match_name = data.get("match_name") or data.get("event_name") or "Live Cricket Fixture"
        headline = headline or f"Sports schedule: {match_name}"
        section_deltas = {"SNACKS_PARTY": round(18.0 * severity, 2), "COLD_DRINKS_ICE_CREAM": round(10.0 * severity, 2)}
    elif kafka_topic == "signals.wms.inventory":
        stock_pct = float(data.get("in_stock_pct", data.get("stock_pct", 88.0)) or 88.0)
        severity = float(severity) if severity is not None else round(max(0.0, min(1.0, (100.0 - stock_pct) / 100.0)), 3)
        numeric_value = float(numeric_value) if numeric_value is not None else round(stock_pct, 2)
        sku = str(data.get("sku_category") or data.get("section_id") or "GROCERY_ESSENTIALS").upper()
        headline = headline or f"WMS inventory for {sku}: {stock_pct:.1f}% in stock"
        if stock_pct < 20.0:
            section_deltas = {sku: -100.0}
    elif kafka_topic == "signals.app.clickstream":
        velocity = float(data.get("search_velocity_ratio", data.get("event_count", 1.2)) or 1.2)
        severity = float(severity) if severity is not None else min(1.0, max(0.0, velocity / 3.0))
        numeric_value = float(numeric_value) if numeric_value is not None else round(velocity, 3)
        term = data.get("search_term") or data.get("category") or "trending_category"
        headline = headline or f"App clickstream velocity {velocity:.2f}x on {term}"
    elif kafka_topic == "signals.nearby.pois":
        poi_count = float(data.get("poi_count", 12.0) or 12.0)
        severity = float(severity) if severity is not None else min(1.0, poi_count / 50.0)
        numeric_value = float(numeric_value) if numeric_value is not None else poi_count
        headline = headline or f"Nearby OSM POI cluster ({int(poi_count)} venues)"
    else:
        severity = float(severity) if severity is not None else 0.5
        numeric_value = float(numeric_value) if numeric_value is not None else 0.0
        headline = headline or f"Signal event on {kafka_topic}"

    return {
        "signal_pillar": pillar,
        "connector_name": connector_name,
        "source_tag": source_tag,
        "half_life_minutes": max(1, half_life),
        "ttl_minutes": max(15, ttl_minutes),
        "severity_score": max(0.0, min(1.0, float(severity))),
        "numeric_value": float(numeric_value),
        "numeric_unit": numeric_unit,
        "headline_summary": headline,
        "fallback_section_deltas": section_deltas,
    }


def normalize_signal_row_for_clickhouse(
    kafka_topic: str,
    raw_json: str,
    ingested_at_utc: datetime | None = None,
) -> list[Any] | None:
    """Normalize any `signals.*` Kafka message (v1.0 SignalEnvelope or legacy) into a ClickHouse row.

    Returns a 22-element list matching `LIVE_SIGNALS_COLUMNS`, or `None` if `raw_json` is invalid JSON.
    """
    try:
        data = json.loads(raw_json)
    except (TypeError, ValueError, json.JSONDecodeError):
        return None
    if not isinstance(data, dict):
        return None

    now_utc = (ingested_at_utc or datetime.now(UTC)).astimezone(UTC)
    event_ts_utc = _parse_iso_utc(data.get("event_ts_utc") or data.get("ts_utc"), now_utc)
    derived = _derive_legacy_fields(kafka_topic, data)

    default_expires = event_ts_utc + timedelta(minutes=derived["ttl_minutes"])
    expires_at_utc = _parse_iso_utc(data.get("expires_at_utc"), default_expires)

    digest = hashlib.sha256(raw_json.encode("utf-8")).hexdigest()[:24]
    event_id = str(data.get("event_id") or f"sig-{digest}")
    event_key = str(
        data.get("event_key")
        or f"{derived['signal_pillar']}:{data.get('pin_code') or 'CITY_WIDE'}:{digest[:12]}"
    )

    section_deltas_raw = data.get("section_deltas_json")
    if section_deltas_raw is None:
        section_deltas_raw = data.get("section_deltas") or derived["fallback_section_deltas"]
    section_deltas_json = _as_json_string(section_deltas_raw, "{}")

    affected_sections_raw = data.get("affected_sections_json")
    if affected_sections_raw is None:
        affected_sections_raw = data.get("affected_sections")
        if affected_sections_raw is None and isinstance(section_deltas_raw, dict):
            affected_sections_raw = list(section_deltas_raw.keys())
    affected_sections_json = _as_json_string(affected_sections_raw, "[]")

    confidence = float(data.get("confidence", 0.78) or 0.78)
    confidence = max(0.0, min(1.0, confidence))

    return [
        str(data.get("schema_version") or "1.0"),
        event_id,
        event_ts_utc,
        now_utc,
        expires_at_utc,
        int(derived["half_life_minutes"]),
        str(derived["connector_name"]),
        str(kafka_topic),
        str(derived["signal_pillar"]),
        event_key,
        str(data.get("city_id") or "unknown"),
        str(data.get("pin_code") or "CITY_WIDE"),
        str(data.get("data_source") or data.get("source") or kafka_topic),
        str(derived["source_tag"]),
        float(derived["severity_score"]),
        float(derived["numeric_value"]),
        str(derived["numeric_unit"]),
        str(derived["headline_summary"]),
        affected_sections_json,
        section_deltas_json,
        confidence,
        raw_json,
    ]


def rows_to_live_signals_payload(
    rows: Iterable[Any],
    ingested_at_utc: datetime | None = None,
) -> list[list[Any]]:
    """Convert collected Spark `(kafka_topic, raw_json)` rows into ClickHouse insert rows."""
    now_utc = (ingested_at_utc or datetime.now(UTC)).astimezone(UTC)
    payload: list[list[Any]] = []
    for row in rows:
        topic = row["kafka_topic"] if isinstance(row, dict) else getattr(row, "kafka_topic", "")
        raw = row["raw_json"] if isinstance(row, dict) else getattr(row, "raw_json", "")
        if not topic or not raw:
            continue
        normalized = normalize_signal_row_for_clickhouse(str(topic), str(raw), ingested_at_utc=now_utc)
        if normalized is not None:
            payload.append(normalized)
    return payload


class ClickHouseLiveSignalsWriter:
    """Thread-safe `foreachBatch` sink that upserts `signals.*` into `live_pillar_signals`."""

    def __init__(
        self,
        host: str | None = None,
        port: int | None = None,
        database: str | None = None,
        username: str | None = None,
        password: str | None = None,
        max_retries: int = 3,
    ) -> None:
        self.host = host or os.getenv("CLICKHOUSE_HOST", "clickhouse")
        self.port = int(port or os.getenv("CLICKHOUSE_PORT", "8123"))
        self.database = database or os.getenv("CLICKHOUSE_DB", "geosurge_olap")
        self.username = username or os.getenv("CLICKHOUSE_USER", "geosurge")
        self.password = password or os.getenv("CLICKHOUSE_PASSWORD", "geosurge_dev")
        self.max_retries = max(1, max_retries)
        self._client: Any = None

    def _get_client(self) -> Any:
        if self._client is None:
            import clickhouse_connect

            self._client = clickhouse_connect.get_client(
                host=self.host,
                port=self.port,
                username=self.username,
                password=self.password,
                database=self.database,
                connect_timeout=5,
                send_receive_timeout=10,
            )
        return self._client

    def _reset_client(self) -> None:
        if self._client is not None:
            try:
                self._client.close()
            except Exception:
                pass
            self._client = None

    def write_payload(self, payload: list[list[Any]], batch_id: int = 0) -> int:
        if not payload:
            return 0

        start_mono = time.monotonic()
        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                client = self._get_client()
                client.insert(
                    table="live_pillar_signals",
                    data=payload,
                    column_names=LIVE_SIGNALS_COLUMNS,
                    database=self.database,
                )
                elapsed_ms = (time.monotonic() - start_mono) * 1000.0
                logger.info(
                    "Batch %s upserted %d signal rows to %s.live_pillar_signals in %.1f ms",
                    batch_id,
                    len(payload),
                    self.database,
                    elapsed_ms,
                )
                return len(payload)
            except Exception as exc:
                last_exc = exc
                self._reset_client()
                if attempt >= self.max_retries:
                    break
                logger.warning(
                    "ClickHouse live_pillar_signals insert retry %d/%d for batch %s failed (%s)",
                    attempt,
                    self.max_retries,
                    batch_id,
                    exc,
                )
                time.sleep(0.5 * attempt)

        assert last_exc is not None
        raise last_exc

    def __call__(self, batch_df: Any, batch_id: int) -> None:
        collected = batch_df.select("kafka_topic", "raw_json").collect()
        if not collected:
            return
        payload = rows_to_live_signals_payload(collected)
        self.write_payload(payload, batch_id=batch_id)


def start_hot_signals_stream(
    spark: Any,
    bootstrap_servers: str,
    checkpoint_location: str,
    starting_offsets: str = "earliest",
    writer: ClickHouseLiveSignalsWriter | None = None,
) -> Any:
    """Start the hot-path `signals.*` regex -> ClickHouse `live_pillar_signals` stream."""
    raw_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribePattern", SIGNALS_TOPIC_PATTERN)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
        .selectExpr(
            "CAST(topic AS STRING) AS kafka_topic",
            "CAST(value AS STRING) AS raw_json",
        )
        .filter("raw_json IS NOT NULL")
    )
    sink = writer or ClickHouseLiveSignalsWriter()
    query = (
        raw_df.writeStream.queryName("hot-signals-clickhouse")
        .outputMode("append")
        .trigger(processingTime=SIGNALS_PROCESSING_TIME)
        .option("checkpointLocation", checkpoint_location)
        .foreachBatch(sink)
        .start()
    )
    logger.info(
        "Started hot-path live_pillar_signals stream (pattern=%s, trigger=%s, checkpoint=%s)",
        SIGNALS_TOPIC_PATTERN,
        SIGNALS_PROCESSING_TIME,
        checkpoint_location,
    )
    return query


def main() -> None:
    from lakehouse.spark_session import build_spark_session
    from lakehouse.stream_hot_actuals_to_clickhouse import start_hot_actuals_stream

    parser = argparse.ArgumentParser(
        description="GeoSurge Unified Hot-Path OLAP Streaming (POS + signals.* -> ClickHouse)"
    )
    parser.add_argument(
        "--starting-offsets",
        default=os.getenv("HOT_KAFKA_STARTING_OFFSETS", os.getenv("KAFKA_STARTING_OFFSETS", "earliest")),
        help="Kafka startingOffsets (`earliest` or `latest`).",
    )
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    s3_bucket = os.getenv("S3_BUCKET", "geosurge-warehouse")
    orders_checkpoint = os.getenv(
        "HOT_CHECKPOINT_LOCATION",
        f"s3://{s3_bucket}/checkpoints/hot-clickhouse/",
    )
    signals_checkpoint = os.getenv(
        "HOT_SIGNALS_CHECKPOINT_LOCATION",
        f"s3://{s3_bucket}/checkpoints/hot-signals-clickhouse/",
    )

    spark = build_spark_session("GeoSurge-Hot-OLAP-ClickHouse")
    q_orders = start_hot_actuals_stream(
        spark=spark,
        bootstrap_servers=bootstrap_servers,
        checkpoint_location=orders_checkpoint,
        starting_offsets=args.starting_offsets,
    )
    q_signals = start_hot_signals_stream(
        spark=spark,
        bootstrap_servers=bootstrap_servers,
        checkpoint_location=signals_checkpoint,
        starting_offsets=args.starting_offsets,
    )
    queries = [q_orders, q_signals]

    def _shutdown(signum: int, _frame: Any) -> None:
        logger.info("Received signal %s; stopping %d hot OLAP streams cleanly...", signum, len(queries))
        for query in queries:
            if query.isActive:
                query.stop()
        spark.stop()
        sys.exit(0)

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
