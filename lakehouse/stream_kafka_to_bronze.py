"""Job 1: Continuous Kafka -> Apache Iceberg 1.12.0 Bronze Structured Streaming.

Runs four independent Structured Streaming queries inside a single PySpark 4.1.4 JVM driver
(avoiding multi-stream watermark deadlocks per Guardrail #3 & ADR-03):
  1. `weather.raw.hourly` -> `geosurge_lake.bronze.weather_raw`
  2. `events.local.feed`  -> `geosurge_lake.bronze.events_raw`
  3. `orders.pos.stream`  -> `geosurge_lake.bronze.pos_orders`
  4. `signals.*` (regex)  -> `geosurge_lake.bronze.signal_events_raw`

Query 4 uses Kafka `subscribePattern = "signals\\..*"` so every current and future
`signals.<domain>` connector topic lands automatically in Iceberg Bronze with zero
Spark code edits. Every stream preserves `raw_json` for replay, sets `ingested_at_utc`
in UTC, uses `trigger(processingTime="15 seconds")`, and persists checkpoints.
"""

from __future__ import annotations

import logging
import os
import signal
import sys
from typing import Any

logger = logging.getLogger("geosurge.lakehouse.bronze")

PROCESSING_TIME = "15 seconds"
SIGNALS_TOPIC_PATTERN = r"signals\..*"


def _kafka_read_stream(spark: Any, bootstrap_servers: str, topic: str, starting_offsets: str) -> Any:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
        .selectExpr("CAST(value AS STRING) AS raw_json")
        .filter("raw_json IS NOT NULL")
    )


def _kafka_read_pattern_stream(
    spark: Any,
    bootstrap_servers: str,
    topic_pattern: str,
    starting_offsets: str,
) -> Any:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribePattern", topic_pattern)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
        .selectExpr(
            "CAST(topic AS STRING) AS kafka_topic",
            "CAST(key AS STRING) AS kafka_key",
            "CAST(value AS STRING) AS raw_json",
        )
        .filter("raw_json IS NOT NULL")
    )


def start_bronze_streams(
    spark: Any,
    bootstrap_servers: str,
    checkpoint_base: str,
    starting_offsets: str = "earliest",
) -> list[Any]:
    """Start the 4 independent Kafka -> Iceberg Bronze streaming queries."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import (
        BooleanType,
        DoubleType,
        IntegerType,
        StringType,
        StructField,
        StructType,
    )

    weather_schema = StructType(
        [
            StructField("event_id", StringType(), True),
            StructField("event_ts_utc", StringType(), True),
            StructField("ingested_at_utc", StringType(), True),
            StructField("pin_code", StringType(), True),
            StructField("city_id", StringType(), True),
            StructField("temp_c", DoubleType(), True),
            StructField("apparent_temp_c", DoubleType(), True),
            StructField("precip_mm", DoubleType(), True),
            StructField("rain_mm", DoubleType(), True),
            StructField("humidity_pct", DoubleType(), True),
            StructField("wind_kmh", DoubleType(), True),
            StructField("weather_code", IntegerType(), True),
            StructField("pm25_ugm3", DoubleType(), True),
            StructField("us_aqi", IntegerType(), True),
            StructField("is_forecast", BooleanType(), True),
            StructField("forecast_issued_at_utc", StringType(), True),
            StructField("source", StringType(), True),
        ]
    )

    events_schema = StructType(
        [
            StructField("event_id", StringType(), True),
            StructField("event_ts_utc", StringType(), True),
            StructField("pin_code", StringType(), True),
            StructField("city_id", StringType(), True),
            StructField("event_category", StringType(), True),
            StructField("event_name", StringType(), True),
            StructField("intensity_score", DoubleType(), True),
            StructField("starts_at_utc", StringType(), True),
            StructField("ends_at_utc", StringType(), True),
            StructField("is_city_wide", BooleanType(), True),
        ]
    )

    orders_schema = StructType(
        [
            StructField("order_id", StringType(), True),
            StructField("event_ts_utc", StringType(), True),
            StructField("pin_code", StringType(), True),
            StructField("city_id", StringType(), True),
            StructField("cohort", StringType(), True),
            StructField("sku_category", StringType(), True),
            StructField("order_value_inr", DoubleType(), True),
            StructField("item_count", IntegerType(), True),
            StructField("active_ad_multiplier", DoubleType(), True),
            StructField("is_simulated", BooleanType(), True),
        ]
    )

    # Unified schema supporting v1.0 SignalEnvelope AND legacy signals.* payloads
    signal_envelope_schema = StructType(
        [
            StructField("schema_version", StringType(), True),
            StructField("event_id", StringType(), True),
            StructField("event_ts_utc", StringType(), True),
            StructField("ts_utc", StringType(), True),
            StructField("ingested_at_utc", StringType(), True),
            StructField("expires_at_utc", StringType(), True),
            StructField("half_life_minutes", IntegerType(), True),
            StructField("connector_name", StringType(), True),
            StructField("signal_pillar", StringType(), True),
            StructField("event_key", StringType(), True),
            StructField("city_id", StringType(), True),
            StructField("pin_code", StringType(), True),
            StructField("data_source", StringType(), True),
            StructField("source", StringType(), True),
            StructField("source_tag", StringType(), True),
            StructField("severity_score", DoubleType(), True),
            StructField("numeric_value", DoubleType(), True),
            StructField("numeric_unit", StringType(), True),
            StructField("headline_summary", StringType(), True),
            StructField("affected_sections_json", StringType(), True),
            StructField("section_deltas_json", StringType(), True),
            StructField("confidence", DoubleType(), True),
        ]
    )

    # 1. Weather & Air Quality Stream -> geosurge_lake.bronze.weather_raw
    weather_df = (
        _kafka_read_stream(spark, bootstrap_servers, "weather.raw.hourly", starting_offsets)
        .withColumn("parsed", F.from_json(F.col("raw_json"), weather_schema))
        .filter(F.col("parsed.event_id").isNotNull())
        .select(
            F.col("parsed.event_id").alias("event_id"),
            F.to_timestamp(F.col("parsed.event_ts_utc")).alias("event_ts_utc"),
            F.coalesce(F.to_timestamp(F.col("parsed.ingested_at_utc")), F.current_timestamp()).alias("ingested_at_utc"),
            F.col("parsed.pin_code").alias("pin_code"),
            F.col("parsed.city_id").alias("city_id"),
            F.col("parsed.temp_c").alias("temp_c"),
            F.col("parsed.apparent_temp_c").alias("apparent_temp_c"),
            F.col("parsed.precip_mm").alias("precip_mm"),
            F.col("parsed.rain_mm").alias("rain_mm"),
            F.col("parsed.humidity_pct").alias("humidity_pct"),
            F.col("parsed.wind_kmh").alias("wind_kmh"),
            F.col("parsed.weather_code").alias("weather_code"),
            F.col("parsed.pm25_ugm3").alias("pm25_ugm3"),
            F.col("parsed.us_aqi").alias("us_aqi"),
            F.coalesce(F.col("parsed.is_forecast"), F.lit(False)).alias("is_forecast"),
            F.to_timestamp(F.col("parsed.forecast_issued_at_utc")).alias("forecast_issued_at_utc"),
            F.coalesce(F.col("parsed.source"), F.lit("open-meteo")).alias("source"),
            F.col("raw_json"),
        )
    )
    q_weather = (
        weather_df.writeStream.format("iceberg")
        .outputMode("append")
        .queryName("bronze-weather")
        .trigger(processingTime=PROCESSING_TIME)
        .option("checkpointLocation", f"{checkpoint_base.rstrip('/')}/weather/")
        .option("fanout-enabled", "true")
        .toTable("geosurge_lake.bronze.weather_raw")
    )

    # 2. Local Events & IPL Stream -> geosurge_lake.bronze.events_raw
    events_df = (
        _kafka_read_stream(spark, bootstrap_servers, "events.local.feed", starting_offsets)
        .withColumn("parsed", F.from_json(F.col("raw_json"), events_schema))
        .filter(F.col("parsed.event_id").isNotNull())
        .select(
            F.col("parsed.event_id").alias("event_id"),
            F.to_timestamp(F.col("parsed.event_ts_utc")).alias("event_ts_utc"),
            F.current_timestamp().alias("ingested_at_utc"),
            F.col("parsed.pin_code").alias("pin_code"),
            F.col("parsed.city_id").alias("city_id"),
            F.col("parsed.event_category").alias("event_category"),
            F.col("parsed.event_name").alias("event_name"),
            F.col("parsed.intensity_score").alias("intensity_score"),
            F.to_timestamp(F.col("parsed.starts_at_utc")).alias("starts_at_utc"),
            F.to_timestamp(F.col("parsed.ends_at_utc")).alias("ends_at_utc"),
            F.coalesce(F.col("parsed.is_city_wide"), F.lit(True)).alias("is_city_wide"),
            F.col("raw_json"),
        )
    )
    q_events = (
        events_df.writeStream.format("iceberg")
        .outputMode("append")
        .queryName("bronze-events")
        .trigger(processingTime=PROCESSING_TIME)
        .option("checkpointLocation", f"{checkpoint_base.rstrip('/')}/events/")
        .option("fanout-enabled", "true")
        .toTable("geosurge_lake.bronze.events_raw")
    )

    # 3. POS Orders Stream -> geosurge_lake.bronze.pos_orders
    orders_df = (
        _kafka_read_stream(spark, bootstrap_servers, "orders.pos.stream", starting_offsets)
        .withColumn("parsed", F.from_json(F.col("raw_json"), orders_schema))
        .filter(F.col("parsed.order_id").isNotNull())
        .select(
            F.col("parsed.order_id").alias("order_id"),
            F.to_timestamp(F.col("parsed.event_ts_utc")).alias("event_ts_utc"),
            F.current_timestamp().alias("ingested_at_utc"),
            F.col("parsed.pin_code").alias("pin_code"),
            F.col("parsed.city_id").alias("city_id"),
            F.col("parsed.cohort").alias("cohort"),
            F.col("parsed.sku_category").alias("sku_category"),
            F.col("parsed.order_value_inr").alias("order_value_inr"),
            F.col("parsed.item_count").alias("item_count"),
            F.coalesce(F.col("parsed.active_ad_multiplier"), F.lit(1.0)).alias("active_ad_multiplier"),
            F.coalesce(F.col("parsed.is_simulated"), F.lit(True)).alias("is_simulated"),
            F.col("raw_json"),
        )
    )
    q_orders = (
        orders_df.writeStream.format("iceberg")
        .outputMode("append")
        .queryName("bronze-orders")
        .trigger(processingTime=PROCESSING_TIME)
        .option("checkpointLocation", f"{checkpoint_base.rstrip('/')}/orders/")
        .option("fanout-enabled", "true")
        .toTable("geosurge_lake.bronze.pos_orders")
    )

    # 4. Unified Auto-Discovered Signals Stream (`signals.*`) -> geosurge_lake.bronze.signal_events_raw
    derived_pillar = F.regexp_replace(
        F.regexp_replace(F.col("kafka_topic"), r"^signals\.", ""),
        r"\.",
        "_",
    )
    derived_event_ts = F.coalesce(
        F.to_timestamp(F.col("parsed.event_ts_utc")),
        F.to_timestamp(F.col("parsed.ts_utc")),
        F.current_timestamp(),
    )
    derived_ingested_ts = F.coalesce(
        F.to_timestamp(F.col("parsed.ingested_at_utc")),
        F.current_timestamp(),
    )
    signals_df = (
        _kafka_read_pattern_stream(spark, bootstrap_servers, SIGNALS_TOPIC_PATTERN, starting_offsets)
        .withColumn("parsed", F.from_json(F.col("raw_json"), signal_envelope_schema))
        .select(
            F.coalesce(F.col("parsed.schema_version"), F.lit("1.0")).alias("schema_version"),
            F.coalesce(F.col("parsed.event_id"), F.sha2(F.col("raw_json"), 256)).alias("event_id"),
            derived_event_ts.alias("event_ts_utc"),
            derived_ingested_ts.alias("ingested_at_utc"),
            F.coalesce(
                F.to_timestamp(F.col("parsed.expires_at_utc")),
                F.expr("current_timestamp() + INTERVAL 3 HOURS"),
            ).alias("expires_at_utc"),
            F.coalesce(F.col("parsed.half_life_minutes"), F.lit(60)).cast("int").alias("half_life_minutes"),
            F.coalesce(
                F.col("parsed.connector_name"),
                F.concat(F.lit("geosurge-connector-"), F.regexp_replace(derived_pillar, "_", "-")),
            ).alias("connector_name"),
            F.col("kafka_topic"),
            F.coalesce(F.col("parsed.signal_pillar"), derived_pillar).alias("signal_pillar"),
            F.coalesce(
                F.col("parsed.event_key"),
                F.col("parsed.event_id"),
                F.col("kafka_key"),
                F.sha2(F.col("raw_json"), 256),
            ).alias("event_key"),
            F.coalesce(F.col("parsed.city_id"), F.lit("unknown")).alias("city_id"),
            F.coalesce(F.col("parsed.pin_code"), F.lit("CITY_WIDE")).alias("pin_code"),
            F.coalesce(F.col("parsed.data_source"), F.col("parsed.source"), F.col("kafka_topic")).alias("data_source"),
            F.coalesce(F.col("parsed.source_tag"), F.lit("LIVE_DOCKER_OPS")).alias("source_tag"),
            F.coalesce(F.col("parsed.severity_score"), F.lit(0.5)).cast("double").alias("severity_score"),
            F.coalesce(F.col("parsed.numeric_value"), F.lit(0.0)).cast("double").alias("numeric_value"),
            F.coalesce(F.col("parsed.numeric_unit"), F.lit("score")).alias("numeric_unit"),
            F.coalesce(F.col("parsed.headline_summary"), F.col("kafka_topic")).alias("headline_summary"),
            F.coalesce(F.col("parsed.affected_sections_json"), F.lit("[]")).alias("affected_sections_json"),
            F.coalesce(F.col("parsed.section_deltas_json"), F.lit("{}")).alias("section_deltas_json"),
            F.coalesce(F.col("parsed.confidence"), F.lit(0.75)).cast("double").alias("confidence"),
            F.col("raw_json"),
        )
    )
    q_signals = (
        signals_df.writeStream.format("iceberg")
        .outputMode("append")
        .queryName("bronze-signals-all")
        .trigger(processingTime=PROCESSING_TIME)
        .option("checkpointLocation", f"{checkpoint_base.rstrip('/')}/signals/")
        .option("fanout-enabled", "true")
        .toTable("geosurge_lake.bronze.signal_events_raw")
    )

    logger.info(
        "Started 4 Bronze streaming queries (weather, events, orders, signals.* regex=%s) with trigger=%s",
        SIGNALS_TOPIC_PATTERN,
        PROCESSING_TIME,
    )
    return [q_weather, q_events, q_orders, q_signals]


def main() -> None:
    from lakehouse.spark_session import build_spark_session, init_iceberg_tables

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    s3_bucket = os.getenv("S3_BUCKET", "geosurge-warehouse")
    checkpoint_base = os.getenv("BRONZE_CHECKPOINT_BASE", f"s3://{s3_bucket}/checkpoints/bronze")
    starting_offsets = os.getenv("KAFKA_STARTING_OFFSETS", "earliest")

    spark = build_spark_session("GeoSurge-Bronze-Kafka-Streams")
    init_iceberg_tables(spark)

    queries = start_bronze_streams(
        spark=spark,
        bootstrap_servers=bootstrap_servers,
        checkpoint_base=checkpoint_base,
        starting_offsets=starting_offsets,
    )

    def _shutdown(signum: int, _frame: Any) -> None:
        logger.info("Received signal %s; stopping %d streaming queries cleanly...", signum, len(queries))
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

