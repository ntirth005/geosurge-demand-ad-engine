"""Stage 2 Lakehouse & ClickHouse OLAP contract and snapshot verification suite (Step 2.4).

Covers both:
1. Offline DDL, schema alignment, and Guardrail #2 (UTC timestamp) contract checks.
2. Live Docker verification against Iceberg REST + SeaweedFS S3 + ClickHouse 24.10
   (snapshot history, zero null/duplicate keys in Silver & Gold, UTC/IST alignment,
   and ClickHouse ReplacingMergeTree + View schema/data alignment).

Set `GEOSURGE_REQUIRE_LIVE_LAKEHOUSE=1` to fail hard instead of skipping if live
ClickHouse or Iceberg REST endpoints are unreachable.
"""

from __future__ import annotations

import json
import os
import re
import socket
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from lakehouse.batch_medallion_silver_gold import (
    GOLD_TABLE,
    HOURLY_ACTUALS_COLUMNS,
    SILVER_TABLE,
    build_hour_window,
    silver_rows_to_actuals_payload,
)
from lakehouse.stream_hot_actuals_to_clickhouse import (
    HOT_ORDERS_COLUMNS,
    rows_to_clickhouse_payload,
)
from scripts.bench_clickhouse import (
    GOLD_DEMAND_SCORES_COLUMNS,
    build_seed_rows,
)
from shared import load_pincodes_raw

REPO_ROOT = Path(__file__).resolve().parent.parent
CLICKHOUSE_SQL_PATH = REPO_ROOT / "infra" / "clickhouse" / "01_init_olap.sql"
ICEBERG_SQL_PATH = REPO_ROOT / "infra" / "iceberg" / "init_tables.sql"

REQUIRE_LIVE = os.getenv("GEOSURGE_REQUIRE_LIVE_LAKEHOUSE", "0") == "1"

EXPECTED_GOLD_FEATURE_COLUMNS = [
    "ist_hour",
    "ist_dow",
    "hour_sin",
    "hour_cos",
    "dow_sin",
    "dow_cos",
    "is_weekend",
    "is_meal_peak",
    "temp_c",
    "apparent_temp_c",
    "temp_delta_2h",
    "temp_anomaly_city_c",
    "precip_mm",
    "precip_rolling_3h",
    "precip_rolling_6h",
    "precip_delta_1h",
    "is_heavy_rain",
    "humidity_pct",
    "wind_kmh",
    "pm25_ugm3",
    "us_aqi",
    "is_severe_aqi",
    "event_intensity",
    "is_cricket_window",
    "is_festival_day",
    "orders_lag_24h",
    "orders_lag_168h",
    "orders_rolling_std_24h",
    "baseline_hourly_orders",
]


def _extract_sql_table_columns(sql_text: str, table_name: str) -> list[str]:
    """Parse column names inside a `CREATE TABLE [IF NOT EXISTS] <table_name> (...)` DDL."""
    pattern = re.compile(
        rf"CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?{re.escape(table_name)}\s*\((.*?)\)\s*(?:ENGINE|USING|PARTITIONED)",
        re.IGNORECASE | re.DOTALL,
    )
    match = pattern.search(sql_text)
    assert match is not None, f"DDL block for {table_name} not found"
    body = match.group(1)
    cols: list[str] = []
    for raw_line in body.splitlines():
        line = raw_line.split("--", 1)[0].strip().rstrip(",")
        if not line:
            continue
        col_name = line.split()[0].strip("`")
        if col_name.upper() in {"PRIMARY", "CONSTRAINT", "INDEX"}:
            continue
        cols.append(col_name)
    return cols


def _can_reach_tcp(host: str, port: int, timeout_s: float = 1.5) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout_s):
            return True
    except OSError:
        return False


def _can_reach_iceberg_rest() -> bool:
    uri = os.getenv("ICEBERG_REST_URI", "http://iceberg-rest:8181").rstrip("/")
    try:
        with urllib.request.urlopen(f"{uri}/v1/config", timeout=2.0) as resp:
            return resp.status == 200
    except Exception:
        return False


# ---------------------------------------------------------------------------
# 1. Static / Offline Lakehouse & ClickHouse Contract Tests
# ---------------------------------------------------------------------------


def test_clickhouse_ddl_column_alignment() -> None:
    sql_text = CLICKHOUSE_SQL_PATH.read_text(encoding="utf-8")

    assert _extract_sql_table_columns(sql_text, "geosurge_olap.hot_orders_minute") == HOT_ORDERS_COLUMNS
    assert _extract_sql_table_columns(sql_text, "geosurge_olap.hourly_actuals") == HOURLY_ACTUALS_COLUMNS
    assert _extract_sql_table_columns(sql_text, "geosurge_olap.gold_demand_scores") == GOLD_DEMAND_SCORES_COLUMNS

    # Verify all ClickHouse timestamps explicitly enforce UTC timezone
    utc_dt_matches = re.findall(r"DateTime\('UTC'\)", sql_text)
    assert len(utc_dt_matches) >= 8, "Expected DateTime('UTC') on all ClickHouse timestamp columns"
    assert "ReplacingMergeTree" in sql_text
    assert "geosurge_olap.hourly_actuals_vs_forecast" in sql_text


def test_iceberg_ddl_silver_and_gold_columns() -> None:
    sql_text = ICEBERG_SQL_PATH.read_text(encoding="utf-8")

    silver_cols = _extract_sql_table_columns(sql_text, SILVER_TABLE)
    for required in (
        "pin_code",
        "city_id",
        "cohort",
        "hour_utc",
        "order_count",
        "gmv_inr",
        "avg_order_value_inr",
        "avg_active_multiplier",
        "updated_at_utc",
    ):
        assert required in silver_cols, f"Missing Silver column {required}"

    gold_cols = _extract_sql_table_columns(sql_text, GOLD_TABLE)
    for required in ["pin_code", "city_id", "cohort", "hour_utc", *EXPECTED_GOLD_FEATURE_COLUMNS, "target_order_count", "updated_at_utc"]:
        assert required in gold_cols, f"Missing Gold column {required}"


def test_utc_timestamp_enforcement_across_lakehouse_writers() -> None:
    sample_epoch = int(datetime(2026, 12, 1, 19, 0, 0, tzinfo=timezone.utc).timestamp())
    hot_payload, max_ep = rows_to_clickhouse_payload(
        [
            {
                "city_id": "BOM",
                "pin_code": "400053",
                "cohort": "TREATMENT",
                "minute_epoch_s": sample_epoch,
                "order_count": 5,
                "gmv_inr": 1950.5,
                "avg_active_multiplier": 1.35,
                "max_event_epoch_s": sample_epoch + 15.0,
            }
        ]
    )
    assert len(hot_payload) == 1
    assert hot_payload[0][3] == datetime.fromtimestamp(sample_epoch, tz=timezone.utc)
    assert hot_payload[0][3].utcoffset() == timedelta(0)
    assert hot_payload[0][7].utcoffset() == timedelta(0)
    assert max_ep == float(sample_epoch + 15.0)

    actuals_payload = silver_rows_to_actuals_payload(
        [
            {
                "city_id": "BLR",
                "pin_code": "560034",
                "cohort": "CONTROL",
                "hour_epoch_s": sample_epoch,
                "order_count": 12,
                "gmv_inr": 4800.12345,
                "avg_active_multiplier": 1.0,
            }
        ]
    )
    assert len(actuals_payload) == 1
    assert actuals_payload[0][3] == datetime.fromtimestamp(sample_epoch, tz=timezone.utc)
    assert actuals_payload[0][3].utcoffset() == timedelta(0)
    assert actuals_payload[0][5] == 4800.1235
    assert actuals_payload[0][7].utcoffset() == timedelta(0)

    # IST input normalized to whole UTC hour
    ist_tz = timezone(timedelta(hours=5, minutes=30))
    ist_end = datetime(2026, 12, 2, 0, 42, 15, tzinfo=ist_tz)  # == 2026-12-01T19:12:15Z
    win_start, win_end = build_hour_window(lookback_hours=6, end_hour_utc=ist_end)
    assert win_end == datetime(2026, 12, 1, 19, 0, 0, tzinfo=timezone.utc)
    assert win_start == datetime(2026, 12, 1, 14, 0, 0, tzinfo=timezone.utc)


def test_benchmark_seed_rows_align_with_gold_demand_scores_contract() -> None:
    pincodes = load_pincodes_raw()
    assert len(pincodes) == 30
    seed_rows = build_seed_rows(base_hour_utc=datetime(2026, 12, 1, 19, 0, 0, tzinfo=timezone.utc), hours=24)
    assert len(seed_rows) == 720
    cohorts = {row[1]: row[5] for row in seed_rows}
    assert sum(1 for c in cohorts.values() if c == "TREATMENT") == 15
    assert sum(1 for c in cohorts.values() if c == "CONTROL") == 15
    for row in seed_rows[:30]:
        assert len(row) == len(GOLD_DEMAND_SCORES_COLUMNS)
        assert row[6].utcoffset() == timedelta(0)
        assert row[21].utcoffset() == timedelta(0)
        parsed = json.loads(row[18])
        assert isinstance(parsed, list) and len(parsed) >= 1


# ---------------------------------------------------------------------------
# 2. Live ClickHouse OLAP Fixtures & Integration Tests
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def ch_client() -> Any:
    clickhouse_connect = pytest.importorskip("clickhouse_connect")
    host = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    port = int(os.getenv("CLICKHOUSE_PORT", "8123"))
    if not _can_reach_tcp(host, port):
        msg = f"ClickHouse not reachable at {host}:{port}"
        if REQUIRE_LIVE:
            pytest.fail(msg)
        pytest.skip(msg)

    client = clickhouse_connect.get_client(
        host=host,
        port=port,
        username=os.getenv("CLICKHOUSE_USER", "geosurge"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "geosurge_dev"),
        database=os.getenv("CLICKHOUSE_DB", "geosurge_olap"),
        connect_timeout=5,
        send_receive_timeout=15,
    )
    yield client
    client.close()


def test_live_clickhouse_engines_sorting_keys_and_utc_types(ch_client: Any) -> None:
    expected_tables = {
        "hot_orders_minute": ("ReplacingMergeTree", "city_id, pin_code, cohort, minute_utc"),
        "gold_demand_scores": ("ReplacingMergeTree", "city_id, pin_code, forecast_hour_utc"),
        "hourly_actuals": ("ReplacingMergeTree", "city_id, cohort, pin_code, hour_utc"),
        "hourly_ad_spend": ("ReplacingMergeTree", "city_id, cohort, pin_code, hour_utc"),
    }
    rows = ch_client.query(
        """
        SELECT name, engine, sorting_key
        FROM system.tables
        WHERE database = 'geosurge_olap'
        """
    ).result_rows
    by_name = {r[0]: (r[1], r[2]) for r in rows}

    for tbl, (engine, sorting_key) in expected_tables.items():
        assert tbl in by_name, f"Missing ClickHouse table geosurge_olap.{tbl}"
        assert by_name[tbl][0] == engine
        assert by_name[tbl][1] == sorting_key

    assert "hourly_actuals_vs_forecast" in by_name
    assert by_name["hourly_actuals_vs_forecast"][0] == "View"

    ts_cols = ch_client.query(
        """
        SELECT table, name, type
        FROM system.columns
        WHERE database = 'geosurge_olap'
          AND name IN ('minute_utc', 'forecast_hour_utc', 'scored_at_utc', 'hour_utc', 'updated_at_utc')
        """
    ).result_rows
    assert len(ts_cols) >= 8
    for tbl, col_name, col_type in ts_cols:
        assert col_type == "DateTime('UTC')", f"{tbl}.{col_name} has non-UTC type {col_type}"


def test_live_clickhouse_actuals_dedup_and_view_integrity(ch_client: Any) -> None:
    row = ch_client.query(
        """
        SELECT
            count() AS total_rows,
            uniqExact(pin_code, hour_utc) AS distinct_keys,
            countIf(empty(pin_code) OR empty(city_id) OR empty(cohort)) AS empty_keys
        FROM geosurge_olap.hourly_actuals FINAL
        """
    ).first_row
    total_rows, distinct_keys, empty_keys = int(row[0]), int(row[1]), int(row[2])
    assert total_rows > 0, "geosurge_olap.hourly_actuals is empty (run batch ETL first)"
    assert total_rows == distinct_keys
    assert empty_keys == 0

    view_count = int(ch_client.command("SELECT count() FROM geosurge_olap.hourly_actuals_vs_forecast"))
    assert view_count == total_rows


# ---------------------------------------------------------------------------
# 3. Live PySpark + Iceberg Snapshot & Medallion Integrity Tests
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def spark_session() -> Any:
    pytest.importorskip("pyspark")
    if not _can_reach_iceberg_rest():
        msg = "Iceberg REST catalog not reachable"
        if REQUIRE_LIVE:
            pytest.fail(msg)
        pytest.skip(msg)

    from lakehouse.spark_session import build_spark_session

    spark = build_spark_session("GeoSurge-Stage2-ContractTests")
    yield spark
    spark.stop()


def test_live_iceberg_tables_and_snapshot_history(spark_session: Any) -> None:
    for table_name in (
        "geosurge_lake.bronze.weather_raw",
        "geosurge_lake.bronze.events_raw",
        "geosurge_lake.bronze.pos_orders",
        SILVER_TABLE,
        GOLD_TABLE,
    ):
        assert spark_session.catalog.tableExists(table_name), f"Missing Iceberg table {table_name}"

    for medallion_table in (SILVER_TABLE, GOLD_TABLE):
        snapshots = spark_session.sql(
            f"SELECT snapshot_id, committed_at, operation FROM {medallion_table}.snapshots ORDER BY committed_at DESC"
        ).collect()
        assert len(snapshots) >= 1, f"{medallion_table} has no committed Iceberg snapshots"
        latest = snapshots[0]
        assert latest["snapshot_id"] is not None
        assert latest["committed_at"] is not None
        assert str(latest["operation"]).lower() in {"append", "overwrite", "replace"}


def test_live_silver_and_gold_zero_null_keys_and_utc_alignment(spark_session: Any) -> None:
    silver_stats = spark_session.sql(
        f"""
        SELECT
            count(*) AS total_rows,
            count(DISTINCT pin_code, hour_utc) AS distinct_keys,
            sum(CASE WHEN pin_code IS NULL OR city_id IS NULL OR cohort IS NULL OR hour_utc IS NULL OR updated_at_utc IS NULL THEN 1 ELSE 0 END) AS null_keys,
            sum(CASE WHEN minute(hour_utc) != 0 OR second(hour_utc) != 0 THEN 1 ELSE 0 END) AS unaligned_hours
        FROM {SILVER_TABLE}
        """
    ).first()
    assert silver_stats["total_rows"] > 0
    assert silver_stats["total_rows"] == silver_stats["distinct_keys"]
    assert silver_stats["null_keys"] == 0
    assert silver_stats["unaligned_hours"] == 0

    null_exprs = " OR ".join(f"{col} IS NULL" for col in [*EXPECTED_GOLD_FEATURE_COLUMNS, "target_order_count"])
    gold_stats = spark_session.sql(
        f"""
        SELECT
            count(*) AS total_rows,
            count(DISTINCT pin_code, hour_utc) AS distinct_keys,
            sum(CASE WHEN pin_code IS NULL OR city_id IS NULL OR cohort IS NULL OR hour_utc IS NULL OR updated_at_utc IS NULL THEN 1 ELSE 0 END) AS null_keys,
            sum(CASE WHEN {null_exprs} THEN 1 ELSE 0 END) AS null_features,
            sum(CASE WHEN hour(from_utc_timestamp(hour_utc, 'Asia/Kolkata')) != ist_hour THEN 1 ELSE 0 END) AS ist_mismatches
        FROM {GOLD_TABLE}
        """
    ).first()
    assert gold_stats["total_rows"] > 0
    assert gold_stats["total_rows"] == gold_stats["distinct_keys"]
    assert gold_stats["null_keys"] == 0
    assert gold_stats["null_features"] == 0
    assert gold_stats["ist_mismatches"] == 0
