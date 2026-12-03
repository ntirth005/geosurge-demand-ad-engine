"""Job 3: Hourly Incremental Medallion Bronze -> Silver -> Gold Iceberg Batch ETL.

Invoked hourly by Apache Airflow 3.4.0 (`dag_hourly_medallion_and_score.py`) or via CLI:
  python -m lakehouse.batch_medallion_silver_gold --lookback-hours 6

Implements Doc 2 Section 2.4 Job 3:
  1. Builds a complete (30 pins x hourly_utc) spatio-temporal spine from `shared/pincodes.json`
     so quiet hours with 0 orders are preserved cleanly (`COALESCE(order_count, 0)`).
  2. Filters `bronze.weather_raw` (`is_forecast = false`), deduplicates per `(pin_code, hour_utc)`
     keeping latest `ingested_at_utc`, aggregates `bronze.pos_orders`, and spatially joins
     `bronze.events_raw` (both city-wide and pin-targeted).
  3. Executes idempotent Iceberg `MERGE INTO geosurge_lake.silver.spatiotemporal_hourly` keyed
     on `(pin_code, hour_utc)`.
  4. Reads `lookback_hours + 168` hours of Silver history, computes all 30 horizon-safe features
     (IST cyclical time, rolling rain/temp windows, city 7d temperature anomaly, t-24h / t-168h
     order lags), and `MERGE INTO`s the target `lookback_hours` window into
     `geosurge_lake.gold.hourly_demand_features`.
"""

from __future__ import annotations

import argparse
import logging
import math
import os
import time
from collections.abc import Iterable
from datetime import datetime, timedelta, timezone
from typing import Any

from shared import load_pincodes_raw

from lakehouse.spark_session import build_spark_session, init_iceberg_tables

logger = logging.getLogger("geosurge.lakehouse.medallion_batch")

SILVER_TABLE = "geosurge_lake.silver.spatiotemporal_hourly"
GOLD_TABLE = "geosurge_lake.gold.hourly_demand_features"
LAG_HISTORY_HOURS = 168

HOURLY_ACTUALS_COLUMNS = [
    "city_id",
    "pin_code",
    "cohort",
    "hour_utc",
    "actual_orders",
    "actual_gmv_inr",
    "avg_active_multiplier",
    "updated_at_utc",
]


def _parse_utc_hour(raw_ts: str | None) -> datetime:
    if raw_ts is None:
        now = datetime.now(timezone.utc)
        return now.replace(minute=0, second=0, microsecond=0)
    cleaned = raw_ts.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    dt = datetime.fromisoformat(cleaned)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.replace(minute=0, second=0, microsecond=0)


def build_hour_window(
    lookback_hours: int,
    end_hour_utc: datetime | None = None,
) -> tuple[datetime, datetime]:
    """Return inclusive `(start_hour_utc, end_hour_utc)` aligned to whole UTC hours."""
    if lookback_hours < 1:
        raise ValueError("lookback_hours must be >= 1")
    end_dt = (end_hour_utc or datetime.now(timezone.utc)).astimezone(timezone.utc).replace(
        minute=0, second=0, microsecond=0
    )
    start_dt = end_dt - timedelta(hours=lookback_hours - 1)
    return start_dt, end_dt


def build_spatiotemporal_spine(
    spark: Any,
    pincodes: list[dict[str, Any]],
    start_hour_utc: datetime,
    end_hour_utc: datetime,
) -> Any:
    """Create a complete `(30 pins x hourly_utc)` spine DataFrame in UTC."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType

    pin_schema = StructType(
        [
            StructField("pin_code", StringType(), False),
            StructField("city_id", StringType(), False),
            StructField("cohort", StringType(), False),
            StructField("baseline_hourly_orders", DoubleType(), False),
        ]
    )
    pin_rows = [
        (
            str(p["pin_code"]),
            str(p["city_id"]),
            str(p["cohort"]),
            float(p["baseline_hourly_orders"]),
        )
        for p in pincodes
    ]
    pins_df = spark.createDataFrame(pin_rows, schema=pin_schema)

    hours: list[tuple[datetime]] = []
    cur = start_hour_utc
    while cur <= end_hour_utc:
        hours.append((cur,))
        cur += timedelta(hours=1)
    hours_df = spark.createDataFrame(hours, schema="hour_utc TIMESTAMP")

    return pins_df.crossJoin(hours_df).select(
        F.col("pin_code"),
        F.col("city_id"),
        F.col("cohort"),
        F.col("hour_utc"),
        F.col("baseline_hourly_orders"),
    )


def merge_bronze_to_silver(
    spark: Any,
    start_hour_utc: datetime,
    end_hour_utc: datetime,
    now_utc: datetime,
) -> int:
    """Aggregate/conform Bronze streams onto the 30-pin hourly spine and MERGE INTO Silver."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    pincodes = load_pincodes_raw()
    spine_df = build_spatiotemporal_spine(spark, pincodes, start_hour_utc, end_hour_utc)

    # 1. Observed Weather & AQI (`is_forecast = false`), latest ingested_at_utc wins per (pin_code, hour_utc)
    weather_window = Window.partitionBy("pin_code", "hour_utc").orderBy(
        F.col("ingested_at_utc").desc(),
        F.col("event_ts_utc").desc(),
    )
    weather_obs_df = (
        spark.table("geosurge_lake.bronze.weather_raw")
        .filter((F.col("is_forecast") == F.lit(False)) | F.col("is_forecast").isNull())
        .withColumn("hour_utc", F.date_trunc("HOUR", F.col("event_ts_utc")))
        .filter((F.col("hour_utc") >= F.lit(start_hour_utc)) & (F.col("hour_utc") <= F.lit(end_hour_utc)))
        .withColumn("_rn", F.row_number().over(weather_window))
        .filter(F.col("_rn") == 1)
        .select(
            F.col("pin_code"),
            F.col("hour_utc"),
            F.col("temp_c").cast("double").alias("temp_c"),
            F.col("apparent_temp_c").cast("double").alias("apparent_temp_c"),
            F.col("precip_mm").cast("double").alias("precip_mm"),
            F.col("humidity_pct").cast("double").alias("humidity_pct"),
            F.col("wind_kmh").cast("double").alias("wind_kmh"),
            F.col("pm25_ugm3").cast("double").alias("pm25_ugm3"),
            F.col("us_aqi").cast("int").alias("us_aqi"),
        )
    )

    # 2. POS Orders deduplicated by order_id then aggregated per (pin_code, hour_utc)
    orders_dedup_window = Window.partitionBy("order_id").orderBy(F.col("ingested_at_utc").desc())
    pos_agg_df = (
        spark.table("geosurge_lake.bronze.pos_orders")
        .withColumn("hour_utc", F.date_trunc("HOUR", F.col("event_ts_utc")))
        .filter((F.col("hour_utc") >= F.lit(start_hour_utc)) & (F.col("hour_utc") <= F.lit(end_hour_utc)))
        .withColumn("_rn", F.row_number().over(orders_dedup_window))
        .filter(F.col("_rn") == 1)
        .groupBy("pin_code", "hour_utc")
        .agg(
            F.count(F.lit(1)).cast("int").alias("order_count"),
            F.sum(F.coalesce(F.col("order_value_inr"), F.lit(0.0))).cast("double").alias("gmv_inr"),
            F.avg(F.col("order_value_inr")).cast("double").alias("avg_order_value_inr"),
            F.avg(F.coalesce(F.col("active_ad_multiplier"), F.lit(1.0))).cast("double").alias("avg_active_multiplier"),
        )
    )

    # 3. Local Events spatial + temporal join (highest intensity event per pin_code + hour_utc)
    events_dedup_window = Window.partitionBy("event_id").orderBy(F.col("ingested_at_utc").desc())
    events_df = (
        spark.table("geosurge_lake.bronze.events_raw")
        .withColumn("_rn", F.row_number().over(events_dedup_window))
        .filter(F.col("_rn") == 1)
        .select(
            F.col("pin_code").alias("e_pin_code"),
            F.col("city_id").alias("e_city_id"),
            F.col("event_category"),
            F.col("intensity_score"),
            F.col("starts_at_utc"),
            F.col("ends_at_utc"),
            F.coalesce(F.col("is_city_wide"), F.lit(True)).alias("is_city_wide"),
            F.col("ingested_at_utc").alias("e_ingested_at_utc"),
        )
    )

    event_rank_window = Window.partitionBy("s_pin_code", "s_hour_utc").orderBy(
        F.col("intensity_score").desc(),
        F.col("e_ingested_at_utc").desc(),
    )
    spine_keys = spine_df.select(
        F.col("pin_code").alias("s_pin_code"),
        F.col("city_id").alias("s_city_id"),
        F.col("hour_utc").alias("s_hour_utc"),
    )
    events_joined_df = (
        spine_keys.join(
            events_df,
            on=(
                (
                    (F.col("is_city_wide") & (F.col("e_city_id") == F.col("s_city_id")))
                    | ((~F.col("is_city_wide")) & (F.col("e_pin_code") == F.col("s_pin_code")))
                )
                & (F.col("s_hour_utc") >= F.col("starts_at_utc"))
                & (F.col("s_hour_utc") < F.col("ends_at_utc"))
            ),
            how="inner",
        )
        .withColumn("_ev_rn", F.row_number().over(event_rank_window))
        .filter(F.col("_ev_rn") == 1)
        .select(
            F.col("s_pin_code").alias("pin_code"),
            F.col("s_hour_utc").alias("hour_utc"),
            F.col("intensity_score").cast("double").alias("event_intensity"),
            F.col("event_category").cast("string").alias("primary_event_category"),
        )
    )

    silver_stage_df = (
        spine_df.alias("s")
        .join(weather_obs_df.alias("w"), on=["pin_code", "hour_utc"], how="left")
        .join(pos_agg_df.alias("p"), on=["pin_code", "hour_utc"], how="left")
        .join(events_joined_df.alias("e"), on=["pin_code", "hour_utc"], how="left")
        .select(
            F.col("pin_code"),
            F.col("city_id"),
            F.col("cohort"),
            F.col("hour_utc"),
            F.col("temp_c"),
            F.col("apparent_temp_c"),
            F.col("precip_mm"),
            F.col("humidity_pct"),
            F.col("wind_kmh"),
            F.col("pm25_ugm3"),
            F.col("us_aqi"),
            F.coalesce(F.col("event_intensity"), F.lit(0.0)).cast("double").alias("event_intensity"),
            F.coalesce(F.col("primary_event_category"), F.lit("NONE")).cast("string").alias("primary_event_category"),
            F.coalesce(F.col("order_count"), F.lit(0)).cast("int").alias("order_count"),
            F.coalesce(F.col("gmv_inr"), F.lit(0.0)).cast("double").alias("gmv_inr"),
            F.coalesce(F.col("avg_order_value_inr"), F.lit(0.0)).cast("double").alias("avg_order_value_inr"),
            F.coalesce(F.col("avg_active_multiplier"), F.lit(1.0)).cast("double").alias("avg_active_multiplier"),
            F.lit(now_utc).cast("timestamp").alias("updated_at_utc"),
        )
    )

    # Materialize stage DataFrame cleanly to decouple Iceberg Bronze TableReferences from MERGE INTO planning in Spark 4.1
    materialized_silver = silver_stage_df.localCheckpoint(eager=True)
    materialized_silver.createOrReplaceTempView("tmp_silver_stage")
    staged_count = materialized_silver.count()
    spark.sql(
        f"""
        MERGE INTO {SILVER_TABLE} AS target
        USING tmp_silver_stage AS source
        ON target.pin_code = source.pin_code AND target.hour_utc = source.hour_utc
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    logger.info(
        "Merged %d rows into %s for window [%s, %s]",
        staged_count,
        SILVER_TABLE,
        start_hour_utc.isoformat(),
        end_hour_utc.isoformat(),
    )
    return staged_count


def merge_silver_to_gold(
    spark: Any,
    start_hour_utc: datetime,
    end_hour_utc: datetime,
    now_utc: datetime,
) -> int:
    """Read `lookback + 168h` from Silver, build the 30-feature matrix, and MERGE INTO Gold."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    history_start_utc = start_hour_utc - timedelta(hours=LAG_HISTORY_HOURS)
    pincodes = load_pincodes_raw()
    pin_baselines = spark.createDataFrame(
        [(str(p["pin_code"]), float(p["baseline_hourly_orders"])) for p in pincodes],
        schema="pin_code STRING, baseline_hourly_orders DOUBLE",
    )

    silver_hist_df = (
        spark.table(SILVER_TABLE)
        .filter((F.col("hour_utc") >= F.lit(history_start_utc)) & (F.col("hour_utc") <= F.lit(end_hour_utc)))
        .join(pin_baselines, on="pin_code", how="inner")
        .select(
            F.col("pin_code"),
            F.col("city_id"),
            F.col("cohort"),
            F.col("hour_utc"),
            F.coalesce(F.col("temp_c"), F.lit(28.0)).cast("double").alias("temp_c"),
            F.coalesce(F.col("apparent_temp_c"), F.lit(29.0)).cast("double").alias("apparent_temp_c"),
            F.coalesce(F.col("precip_mm"), F.lit(0.0)).cast("double").alias("precip_mm"),
            F.coalesce(F.col("humidity_pct"), F.lit(60.0)).cast("double").alias("humidity_pct"),
            F.coalesce(F.col("wind_kmh"), F.lit(10.0)).cast("double").alias("wind_kmh"),
            F.coalesce(F.col("pm25_ugm3"), F.lit(18.0)).cast("double").alias("pm25_ugm3"),
            F.coalesce(F.col("us_aqi"), F.lit(60)).cast("int").alias("us_aqi"),
            F.coalesce(F.col("event_intensity"), F.lit(0.0)).cast("double").alias("event_intensity"),
            F.coalesce(F.col("primary_event_category"), F.lit("NONE")).cast("string").alias("primary_event_category"),
            F.coalesce(F.col("order_count"), F.lit(0)).cast("double").alias("order_count"),
            F.col("baseline_hourly_orders").cast("double").alias("baseline_hourly_orders"),
        )
    )

    # Exact timestamp-offset lag views (immune to missing-hour gaps if cluster was paused)
    lag_1h = silver_hist_df.select(
        F.col("pin_code"),
        (F.col("hour_utc") + F.expr("INTERVAL 1 HOUR")).alias("hour_utc"),
        F.col("precip_mm").alias("_precip_lag_1h"),
    )
    lag_2h = silver_hist_df.select(
        F.col("pin_code"),
        (F.col("hour_utc") + F.expr("INTERVAL 2 HOURS")).alias("hour_utc"),
        F.col("temp_c").alias("_temp_lag_2h"),
    )
    lag_24h = silver_hist_df.select(
        F.col("pin_code"),
        (F.col("hour_utc") + F.expr("INTERVAL 24 HOURS")).alias("hour_utc"),
        F.col("order_count").alias("_orders_lag_24h"),
    )
    lag_168h = silver_hist_df.select(
        F.col("pin_code"),
        (F.col("hour_utc") + F.expr("INTERVAL 168 HOURS")).alias("hour_utc"),
        F.col("order_count").alias("_orders_lag_168h"),
    )

    w_pin_time = Window.partitionBy("pin_code").orderBy(F.unix_timestamp(F.col("hour_utc")))
    w_city_7d = (
        Window.partitionBy("city_id")
        .orderBy(F.unix_timestamp(F.col("hour_utc")))
        .rangeBetween(-7 * 86400, 0)
    )

    enriched_df = (
        silver_hist_df.withColumn(
            "precip_rolling_3h",
            F.sum("precip_mm").over(w_pin_time.rangeBetween(-2 * 3600, 0)).cast("double"),
        )
        .withColumn(
            "precip_rolling_6h",
            F.sum("precip_mm").over(w_pin_time.rangeBetween(-5 * 3600, 0)).cast("double"),
        )
        .withColumn(
            "orders_rolling_std_24h",
            F.coalesce(
                F.stddev_samp("order_count").over(w_pin_time.rangeBetween(-24 * 3600, -3600)),
                F.lit(0.0),
            ).cast("double"),
        )
        .withColumn("_city_temp_7d_avg", F.avg("temp_c").over(w_city_7d))
        .filter((F.col("hour_utc") >= F.lit(start_hour_utc)) & (F.col("hour_utc") <= F.lit(end_hour_utc)))
        .join(lag_1h, on=["pin_code", "hour_utc"], how="left")
        .join(lag_2h, on=["pin_code", "hour_utc"], how="left")
        .join(lag_24h, on=["pin_code", "hour_utc"], how="left")
        .join(lag_168h, on=["pin_code", "hour_utc"], how="left")
    )

    # Guardrail #2: Convert UTC -> Asia/Kolkata strictly inside feature engineering
    ist_df = enriched_df.withColumn("_ist_ts", F.from_utc_timestamp(F.col("hour_utc"), "Asia/Kolkata")).withColumn(
        "ist_hour", F.hour("_ist_ts").cast("int")
    ).withColumn(
        # Match Python datetime.weekday() (0=Monday .. 6=Sunday)
        "ist_dow",
        F.pmod(F.dayofweek("_ist_ts") + F.lit(5), F.lit(7)).cast("int"),
    )

    gold_stage_df = ist_df.select(
        F.col("pin_code"),
        F.col("city_id"),
        F.col("cohort"),
        F.col("hour_utc"),
        F.col("ist_hour"),
        F.col("ist_dow"),
        F.sin(F.lit(2.0 * math.pi) * F.col("ist_hour") / F.lit(24.0)).cast("double").alias("hour_sin"),
        F.cos(F.lit(2.0 * math.pi) * F.col("ist_hour") / F.lit(24.0)).cast("double").alias("hour_cos"),
        F.sin(F.lit(2.0 * math.pi) * F.col("ist_dow") / F.lit(7.0)).cast("double").alias("dow_sin"),
        F.cos(F.lit(2.0 * math.pi) * F.col("ist_dow") / F.lit(7.0)).cast("double").alias("dow_cos"),
        F.when(F.col("ist_dow").isin(5, 6), 1).otherwise(0).cast("int").alias("is_weekend"),
        F.when((F.col("ist_hour").between(12, 14)) | (F.col("ist_hour").between(19, 22)), 1)
        .otherwise(0)
        .cast("int")
        .alias("is_meal_peak"),
        F.col("temp_c"),
        F.col("apparent_temp_c"),
        F.coalesce(F.col("temp_c") - F.col("_temp_lag_2h"), F.lit(0.0)).cast("double").alias("temp_delta_2h"),
        F.coalesce(F.col("temp_c") - F.col("_city_temp_7d_avg"), F.lit(0.0))
        .cast("double")
        .alias("temp_anomaly_city_c"),
        F.col("precip_mm"),
        F.col("precip_rolling_3h"),
        F.col("precip_rolling_6h"),
        F.coalesce(F.col("precip_mm") - F.col("_precip_lag_1h"), F.lit(0.0)).cast("double").alias("precip_delta_1h"),
        F.when(F.col("precip_mm") >= 7.5, 1).otherwise(0).cast("int").alias("is_heavy_rain"),
        F.col("humidity_pct"),
        F.col("wind_kmh"),
        F.col("pm25_ugm3"),
        F.col("us_aqi"),
        F.when(F.col("us_aqi") >= 200, 1).otherwise(0).cast("int").alias("is_severe_aqi"),
        F.col("event_intensity"),
        F.when((F.col("primary_event_category") == "CRICKET_MATCH") & (F.col("event_intensity") > 0.0), 1)
        .otherwise(0)
        .cast("int")
        .alias("is_cricket_window"),
        F.when((F.col("primary_event_category") == "FESTIVAL") & (F.col("event_intensity") > 0.0), 1)
        .otherwise(0)
        .cast("int")
        .alias("is_festival_day"),
        F.coalesce(F.col("_orders_lag_24h"), F.col("baseline_hourly_orders"))
        .cast("double")
        .alias("orders_lag_24h"),
        F.coalesce(F.col("_orders_lag_168h"), F.col("baseline_hourly_orders"))
        .cast("double")
        .alias("orders_lag_168h"),
        F.col("orders_rolling_std_24h"),
        F.col("baseline_hourly_orders"),
        F.col("order_count").cast("double").alias("target_order_count"),
        F.lit(now_utc).cast("timestamp").alias("updated_at_utc"),
    )

    materialized_gold = gold_stage_df.localCheckpoint(eager=True)
    materialized_gold.createOrReplaceTempView("tmp_gold_stage")
    staged_count = materialized_gold.count()
    spark.sql(
        f"""
        MERGE INTO {GOLD_TABLE} AS target
        USING tmp_gold_stage AS source
        ON target.pin_code = source.pin_code AND target.hour_utc = source.hour_utc
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
    logger.info(
        "Merged %d rows into %s for window [%s, %s]",
        staged_count,
        GOLD_TABLE,
        start_hour_utc.isoformat(),
        end_hour_utc.isoformat(),
    )
    return staged_count


def _get_field(row: Any, key: str, default: Any = None) -> Any:
    if isinstance(row, dict):
        return row.get(key, default)
    return getattr(row, key, default)


def silver_rows_to_actuals_payload(
    rows: Iterable[Any],
    updated_at_utc: datetime | None = None,
) -> list[list[Any]]:
    """Convert collected Silver hourly rows into ClickHouse `hourly_actuals` insert rows."""
    now_utc = (updated_at_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    payload: list[list[Any]] = []
    for row in rows:
        hour_epoch = _get_field(row, "hour_epoch_s")
        if hour_epoch is None:
            continue
        hour_utc = datetime.fromtimestamp(int(hour_epoch), tz=timezone.utc)
        actual_orders = max(0, int(_get_field(row, "order_count", 0) or 0))
        actual_gmv_inr = round(max(0.0, float(_get_field(row, "gmv_inr", 0.0) or 0.0)), 4)
        avg_mult_raw = _get_field(row, "avg_active_multiplier", 1.0)
        avg_mult = float(avg_mult_raw if avg_mult_raw is not None else 1.0)
        payload.append(
            [
                str(_get_field(row, "city_id")),
                str(_get_field(row, "pin_code")),
                str(_get_field(row, "cohort")),
                hour_utc,
                actual_orders,
                actual_gmv_inr,
                avg_mult,
                now_utc,
            ]
        )
    return payload


def sync_silver_actuals_to_clickhouse(
    spark: Any,
    start_hour_utc: datetime,
    end_hour_utc: datetime,
    now_utc: datetime,
    *,
    host: str | None = None,
    port: int | None = None,
    database: str | None = None,
    username: str | None = None,
    password: str | None = None,
    max_retries: int = 3,
) -> int:
    """Sync Silver hourly actual orders & GMV into ClickHouse `geosurge_olap.hourly_actuals`.

    Uses `ReplacingMergeTree(updated_at_utc)` and intentionally leaves `hourly_ad_spend`
    and `gold_demand_scores` untouched so downstream ad spend and forecasts are never overwritten.
    """
    from pyspark.sql import functions as F

    silver_actuals_df = (
        spark.table(SILVER_TABLE)
        .filter((F.col("hour_utc") >= F.lit(start_hour_utc)) & (F.col("hour_utc") <= F.lit(end_hour_utc)))
        .select(
            F.col("city_id"),
            F.col("pin_code"),
            F.col("cohort"),
            F.unix_timestamp(F.col("hour_utc")).alias("hour_epoch_s"),
            F.coalesce(F.col("order_count"), F.lit(0)).cast("int").alias("order_count"),
            F.coalesce(F.col("gmv_inr"), F.lit(0.0)).cast("double").alias("gmv_inr"),
            F.coalesce(F.col("avg_active_multiplier"), F.lit(1.0)).cast("double").alias("avg_active_multiplier"),
        )
    )
    payload = silver_rows_to_actuals_payload(silver_actuals_df.collect(), updated_at_utc=now_utc)
    if not payload:
        logger.info("No Silver rows in [%s, %s] to sync to ClickHouse hourly_actuals", start_hour_utc, end_hour_utc)
        return 0

    ch_host = host or os.getenv("CLICKHOUSE_HOST", "clickhouse")
    ch_port = int(port or os.getenv("CLICKHOUSE_PORT", "8123"))
    ch_db = database or os.getenv("CLICKHOUSE_DB", "geosurge_olap")
    ch_user = username or os.getenv("CLICKHOUSE_USER", "geosurge")
    ch_password = password or os.getenv("CLICKHOUSE_PASSWORD", "geosurge_dev")
    retries = max(1, max_retries)

    import clickhouse_connect

    start_mono = time.monotonic()
    last_exc: Exception | None = None
    for attempt in range(1, retries + 1):
        client = None
        try:
            client = clickhouse_connect.get_client(
                host=ch_host,
                port=ch_port,
                username=ch_user,
                password=ch_password,
                database=ch_db,
                connect_timeout=5,
                send_receive_timeout=15,
            )
            client.insert(
                table="hourly_actuals",
                data=payload,
                column_names=HOURLY_ACTUALS_COLUMNS,
                database=ch_db,
            )
            elapsed_ms = (time.monotonic() - start_mono) * 1000.0
            logger.info(
                "Synced %d Silver rows into %s.hourly_actuals in %.1f ms",
                len(payload),
                ch_db,
                elapsed_ms,
            )
            return len(payload)
        except Exception as exc:
            last_exc = exc
            if attempt >= retries:
                break
            logger.warning(
                "ClickHouse hourly_actuals sync retry %d/%d failed (%s)",
                attempt,
                retries,
                exc,
            )
            time.sleep(min(2.0 * attempt, 5.0))
        finally:
            if client is not None:
                try:
                    client.close()
                except Exception:
                    pass

    assert last_exc is not None
    raise last_exc


def run_medallion_batch(
    spark: Any,
    lookback_hours: int = 6,
    end_hour_utc: datetime | None = None,
    sync_clickhouse: bool = True,
) -> dict[str, Any]:
    """Run Bronze -> Silver -> Gold incremental MERGE INTO + ClickHouse `hourly_actuals` sync."""
    start_dt, end_dt = build_hour_window(lookback_hours=lookback_hours, end_hour_utc=end_hour_utc)
    now_utc = datetime.now(timezone.utc)
    silver_rows = merge_bronze_to_silver(spark, start_dt, end_dt, now_utc)
    gold_rows = merge_silver_to_gold(spark, start_dt, end_dt, now_utc)
    ch_synced_rows = (
        sync_silver_actuals_to_clickhouse(spark, start_dt, end_dt, now_utc)
        if sync_clickhouse
        else 0
    )
    return {
        "start_hour_utc": start_dt.isoformat(),
        "end_hour_utc": end_dt.isoformat(),
        "silver_merged_rows": silver_rows,
        "gold_merged_rows": gold_rows,
        "clickhouse_actuals_synced_rows": ch_synced_rows,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="GeoSurge Hourly Medallion Silver & Gold Batch ETL")
    parser.add_argument(
        "--lookback-hours",
        type=int,
        default=6,
        help="Number of trailing UTC hours (including current hour) to MERGE INTO Silver & Gold.",
    )
    parser.add_argument(
        "--end-hour-utc",
        default=None,
        help="Optional ISO-8601 UTC end hour override (defaults to current truncated UTC hour).",
    )
    parser.add_argument(
        "--skip-clickhouse-sync",
        action="store_true",
        help="Skip syncing Silver hourly actuals to ClickHouse `geosurge_olap.hourly_actuals`.",
    )
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    end_dt = _parse_utc_hour(args.end_hour_utc) if args.end_hour_utc else None

    spark = build_spark_session("GeoSurge-Medallion-Silver-Gold-Batch")
    try:
        init_iceberg_tables(spark)
        summary = run_medallion_batch(
            spark=spark,
            lookback_hours=args.lookback_hours,
            end_hour_utc=end_dt,
            sync_clickhouse=not args.skip_clickhouse_sync,
        )
        logger.info("Medallion batch ETL complete: %s", summary)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
