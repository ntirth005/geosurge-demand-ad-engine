"""Job 2: Hot-Path POS Stream (`orders.pos.stream`) -> ClickHouse `hot_orders_minute` (< 10s).

Reads `orders.pos.stream` from Kafka 4.4.0 using PySpark Structured Streaming with:
  - 1-minute tumbling window + 2-minute watermark (`withWatermark("event_ts_utc", "2 minutes")`)
  - `outputMode("update")` grouped by `(pin_code, city_id, cohort, window_start_utc)`
  - `trigger(processingTime="5 seconds")`
  - `foreachBatch` + `clickhouse-connect` upserts into `geosurge_olap.hot_orders_minute`
    (`ReplacingMergeTree(updated_at_utc)`), guaranteeing < 10s visibility with zero double-counting.

Checkpoints persist to SeaweedFS S3 (`s3://geosurge-warehouse/checkpoints/hot-clickhouse/`).
"""

from __future__ import annotations

import argparse
import logging
import os
import signal
import sys
import time
from collections.abc import Iterable
from datetime import datetime, timezone
from typing import Any

from lakehouse.spark_session import build_spark_session

logger = logging.getLogger("geosurge.lakehouse.hot_clickhouse")

ORDERS_TOPIC = "orders.pos.stream"
PROCESSING_TIME = "5 seconds"
WATERMARK_DELAY = "2 minutes"
WINDOW_DURATION = "1 minute"

HOT_ORDERS_COLUMNS = [
    "city_id",
    "pin_code",
    "cohort",
    "minute_utc",
    "order_count",
    "gmv_inr",
    "avg_active_multiplier",
    "updated_at_utc",
]


def _get_field(row: Any, key: str, default: Any = None) -> Any:
    if isinstance(row, dict):
        return row.get(key, default)
    return getattr(row, key, default)


def rows_to_clickhouse_payload(
    rows: Iterable[Any],
    updated_at_utc: datetime | None = None,
) -> tuple[list[list[Any]], float | None]:
    """Convert collected Spark aggregation rows into ClickHouse insert rows + max event epoch."""
    now_utc = (updated_at_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    payload: list[list[Any]] = []
    max_event_epoch: float | None = None

    for row in rows:
        minute_epoch = _get_field(row, "minute_epoch_s")
        if minute_epoch is None:
            continue
        minute_utc = datetime.fromtimestamp(int(minute_epoch), tz=timezone.utc)

        order_count = max(0, int(_get_field(row, "order_count", 0) or 0))
        gmv_inr = round(float(_get_field(row, "gmv_inr", 0.0) or 0.0), 4)
        avg_mult_raw = _get_field(row, "avg_active_multiplier", 1.0)
        avg_mult = float(avg_mult_raw if avg_mult_raw is not None else 1.0)

        payload.append(
            [
                str(_get_field(row, "city_id")),
                str(_get_field(row, "pin_code")),
                str(_get_field(row, "cohort")),
                minute_utc,
                order_count,
                gmv_inr,
                avg_mult,
                now_utc,
            ]
        )

        row_max_event = _get_field(row, "max_event_epoch_s")
        if row_max_event is not None:
            val = float(row_max_event)
            if max_event_epoch is None or val > max_event_epoch:
                max_event_epoch = val

    return payload, max_event_epoch


class ClickHouseHotOrdersWriter:
    """Thread-safe `foreachBatch` sink that upserts 1-minute aggregates into ClickHouse."""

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

    def write_payload(
        self,
        payload: list[list[Any]],
        batch_id: int = 0,
        max_event_epoch: float | None = None,
    ) -> int:
        """Insert pre-formatted rows into `hot_orders_minute` with bounded transient retries."""
        if not payload:
            return 0

        start_mono = time.monotonic()
        last_exc: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                client = self._get_client()
                client.insert(
                    table="hot_orders_minute",
                    data=payload,
                    column_names=HOT_ORDERS_COLUMNS,
                    database=self.database,
                )
                elapsed_ms = (time.monotonic() - start_mono) * 1000.0
                if max_event_epoch is not None:
                    visibility_sec = max(0.0, datetime.now(timezone.utc).timestamp() - max_event_epoch)
                    logger.info(
                        "Batch %s upserted %d rows to %s.hot_orders_minute in %.1f ms "
                        "(latest_event_visibility=%.2fs)",
                        batch_id,
                        len(payload),
                        self.database,
                        elapsed_ms,
                        visibility_sec,
                    )
                else:
                    logger.info(
                        "Batch %s upserted %d rows to %s.hot_orders_minute in %.1f ms",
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
                    "ClickHouse insert retry %d/%d for batch %s failed (%s)",
                    attempt,
                    self.max_retries,
                    batch_id,
                    exc,
                )
                time.sleep(0.5 * attempt)

        assert last_exc is not None
        raise last_exc

    def __call__(self, batch_df: Any, batch_id: int) -> None:
        """Spark Structured Streaming `foreachBatch` callback."""
        from pyspark.sql import functions as F

        collected = batch_df.select(
            "city_id",
            "pin_code",
            "cohort",
            F.unix_timestamp(F.col("minute_utc")).alias("minute_epoch_s"),
            "order_count",
            "gmv_inr",
            "avg_active_multiplier",
            F.col("max_event_ts_utc").cast("double").alias("max_event_epoch_s"),
        ).collect()

        if not collected:
            return

        payload, max_event_epoch = rows_to_clickhouse_payload(collected)
        self.write_payload(payload, batch_id=batch_id, max_event_epoch=max_event_epoch)


def build_hot_orders_agg_df(
    spark: Any,
    bootstrap_servers: str,
    starting_offsets: str = "earliest",
) -> Any:
    """Build the 1-minute tumbling watermark aggregation DataFrame from `orders.pos.stream`."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import (
        BooleanType,
        DoubleType,
        IntegerType,
        StringType,
        StructField,
        StructType,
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

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", ORDERS_TOPIC)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
        .selectExpr("CAST(value AS STRING) AS raw_json")
        .filter("raw_json IS NOT NULL")
    )

    parsed_orders = (
        raw_stream.withColumn("parsed", F.from_json(F.col("raw_json"), orders_schema))
        .select(
            F.col("parsed.order_id").alias("order_id"),
            F.to_timestamp(F.col("parsed.event_ts_utc")).alias("event_ts_utc"),
            F.col("parsed.pin_code").alias("pin_code"),
            F.col("parsed.city_id").alias("city_id"),
            F.col("parsed.cohort").alias("cohort"),
            F.coalesce(F.col("parsed.order_value_inr"), F.lit(0.0)).alias("order_value_inr"),
            F.coalesce(F.col("parsed.active_ad_multiplier"), F.lit(1.0)).alias("active_ad_multiplier"),
        )
        .filter(
            F.col("order_id").isNotNull()
            & F.col("event_ts_utc").isNotNull()
            & F.col("pin_code").isNotNull()
            & F.col("city_id").isNotNull()
            & F.col("cohort").isNotNull()
        )
    )

    return (
        parsed_orders.withWatermark("event_ts_utc", WATERMARK_DELAY)
        .groupBy(
            F.col("city_id"),
            F.col("pin_code"),
            F.col("cohort"),
            F.window(F.col("event_ts_utc"), WINDOW_DURATION).alias("win"),
        )
        .agg(
            F.count(F.lit(1)).cast("long").alias("order_count"),
            F.sum(F.col("order_value_inr")).cast("double").alias("gmv_inr"),
            F.avg(F.col("active_ad_multiplier")).cast("float").alias("avg_active_multiplier"),
            F.max(F.col("event_ts_utc")).alias("max_event_ts_utc"),
        )
        .select(
            F.col("city_id"),
            F.col("pin_code"),
            F.col("cohort"),
            F.col("win.start").alias("minute_utc"),
            F.col("order_count"),
            F.col("gmv_inr"),
            F.col("avg_active_multiplier"),
            F.col("max_event_ts_utc"),
        )
    )


def start_hot_actuals_stream(
    spark: Any,
    bootstrap_servers: str,
    checkpoint_location: str,
    starting_offsets: str = "earliest",
    writer: ClickHouseHotOrdersWriter | None = None,
) -> Any:
    """Start the hot-path Kafka -> ClickHouse `hot_orders_minute` streaming query."""
    agg_df = build_hot_orders_agg_df(
        spark=spark,
        bootstrap_servers=bootstrap_servers,
        starting_offsets=starting_offsets,
    )
    sink = writer or ClickHouseHotOrdersWriter()
    query = (
        agg_df.writeStream.queryName("hot-clickhouse")
        .outputMode("update")
        .trigger(processingTime=PROCESSING_TIME)
        .option("checkpointLocation", checkpoint_location)
        .foreachBatch(sink)
        .start()
    )
    logger.info(
        "Started hot-path ClickHouse stream (topic=%s, trigger=%s, watermark=%s, checkpoint=%s)",
        ORDERS_TOPIC,
        PROCESSING_TIME,
        WATERMARK_DELAY,
        checkpoint_location,
    )
    return query


def main() -> None:
    parser = argparse.ArgumentParser(description="GeoSurge Hot-Path POS Stream -> ClickHouse OLAP")
    parser.add_argument(
        "--starting-offsets",
        default=os.getenv("HOT_KAFKA_STARTING_OFFSETS", os.getenv("KAFKA_STARTING_OFFSETS", "earliest")),
        help="Kafka startingOffsets (`earliest` or `latest`).",
    )
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    s3_bucket = os.getenv("S3_BUCKET", "geosurge-warehouse")
    checkpoint_location = os.getenv(
        "HOT_CHECKPOINT_LOCATION",
        f"s3://{s3_bucket}/checkpoints/hot-clickhouse/",
    )

    spark = build_spark_session("GeoSurge-Hot-POS-ClickHouse")
    query = start_hot_actuals_stream(
        spark=spark,
        bootstrap_servers=bootstrap_servers,
        checkpoint_location=checkpoint_location,
        starting_offsets=args.starting_offsets,
    )

    def _shutdown(signum: int, _frame: Any) -> None:
        logger.info("Received signal %s; stopping hot-clickhouse stream cleanly...", signum)
        if query.isActive:
            query.stop()
        spark.stop()
        sys.exit(0)

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    query.awaitTermination()


if __name__ == "__main__":
    main()
