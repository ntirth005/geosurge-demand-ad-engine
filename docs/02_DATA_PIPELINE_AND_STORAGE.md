# Document 2: Data Engineering, Streaming & Lakehouse Design

> **Repository:** `geosurge-demand-ad-engine` (**GeoSurge**)
> **Owned By:** Merged Data, ML & UI Squad (Teammates 2 & 3)
> **Build Stages:** Stage 1 (Steps 1.1–1.4) & Stage 2 (Steps 2.1–2.4)

---

## 2.1 Master Spatial Reference (`shared/pincodes.json`)

GeoSurge tracks **30 Indian metro pin codes** across **Bengaluru (`BLR`)**, **Mumbai (`BOM`)**, and **Delhi NCR (`DEL`)**. Each city has exactly **5 `TREATMENT`** and **5 `CONTROL`** pin codes stratified by affluence tier and baseline hourly order volume so Geo-Holdout incrementality testing (Doc 5) is statistically balanced from Day 1.

| City (`city_id`) | Treatment Pin Codes (5) | Control Pin Codes (5) | Representative Zones |
| :--- | :--- | :--- | :--- |
| **Bengaluru (`BLR`)** | `560034` (Koramangala), `560038` (Indiranagar), `560066` (Whitefield), `560102` (HSR Layout), `560001` (MG Road) | `560037` (Marathahalli), `560078` (JP Nagar), `560043` (Kalyan Nagar), `560095` (Koramangala 4th), `560011` (Jayanagar) | Tech parks + residential quick-commerce hubs |
| **Mumbai (`BOM`)** | `400053` (Andheri West), `400050` (Bandra West), `400013` (Lower Parel), `400076` (Powai), `400001` (Fort/Colaba) | `400051` (Bandra East), `400058` (Andheri East), `400072` (Chandivali), `400025` (Prabhadevi), `400064` (Malad West) | Coastal monsoon-sensitive high-density zones |
| **Delhi NCR (`DEL`)** | `110016` (Hauz Khas), `110017` (Malviya Nagar), `122002` (DLF Cyber City), `201301` (Noida Sec 18), `110001` (Connaught Place) | `110024` (Lajpat Nagar), `110048` (Greater Kailash), `122009` (Gurugram Sec 29), `201304` (Noida Sec 62), `110075` (Dwarka) | Extreme summer heat + winter PM2.5 AQI zones |

Each entry in `shared/pincodes.json` MUST follow:
```json
{
  "pin_code": "400053",
  "city_id": "BOM",
  "zone_name": "Andheri West",
  "lat": 19.1363,
  "lon": 72.8277,
  "cohort": "TREATMENT",
  "baseline_hourly_orders": 145.0,
  "avg_order_value_inr": 420.0,
  "dark_store_capacity_hr": 380,
  "spillover_pin_codes": ["400050", "400076"]
}
```
*(Constraint: `spillover_pin_codes` MUST only reference adjacent `TREATMENT` pin codes in the same `city_id` so supply-constrained budget spillover can never leak into a `CONTROL` cohort pin.)*

---

## 2.2 External & Simulated Ingestion Connectors (`ingestion/`)

### 2.2.1 Batched Open-Meteo Weather & Air Quality Poller (`ingestion/weather_poller.py`)
* **Quota Discipline (Guardrail #4):** Open-Meteo allows 10,000 free weighted calls/day without an API key. GeoSurge passes all 30 coordinates as comma-separated query parameters (`latitude=19.13,19.05,...&longitude=72.82,72.83,...`) in **1 Weather HTTP call + 1 Air Quality HTTP call every 15 minutes** (= 192 HTTP requests/day; note Open-Meteo returns a **JSON array** of 30 location objects `[{...}, ...]` for multi-coordinate calls and weights quota by locations × days/14 × vars/10, staying safely within the free tier).
* **Weather Endpoint:**
  `https://api.open-meteo.com/v1/forecast?latitude={lats}&longitude={lons}&current=temperature_2m,apparent_temperature,precipitation,rain,relative_humidity_2m,wind_speed_10m,weather_code&hourly=temperature_2m,apparent_temperature,precipitation,relative_humidity_2m,wind_speed_10m&forecast_days=2&timezone=UTC`
* **Air Quality Endpoint:**
  `https://air-quality-api.open-meteo.com/v1/air-quality?latitude={lats}&longitude={lons}&current=pm2_5,us_aqi,european_aqi&hourly=pm2_5,us_aqi&forecast_days=2&timezone=UTC`
* **Validation & Forecast Fan-Out:** Every parsed record is validated against `shared.schemas.WeatherEvent` (Pydantic v2). Each poll emits both the current snapshot (`"is_forecast": false`) and the next 48 hourly forecast slots (`"is_forecast": true`, tagged with `"forecast_issued_at_utc"`) to `weather.raw.hourly`. Malformed records or HTTP failures publish a structured `DLQEvent` to `dlq.ingestion.errors` instead of crashing the poller loop.

### 2.2.2 Local Events & Holiday Feeder (`ingestion/events_feeder.py`)
* Publishes structured Indian festivals (Diwali, Holi, Ganesh Chaturthi, Independence Day), weekend IPL/international cricket match windows (with stadium/city affinity), and curated local surge events (`shared/events_calendar_2026.json`) into `events.local.feed` every 60 minutes (plus on-demand manual injection via `scripts/simulate_mumbai_monsoon.py`).

### 2.2.3 Causal POS Order Simulator (`ingestion/pos_simulator.py`)
* Emits realistic micro-batched quick-commerce orders every 5 seconds into `orders.pos.stream`.
* **Closed-Loop Feedback:** Every 30 seconds, `pos_simulator.py` polls `GET http://engine:8000/internal/active-boosts` to read active `budget_multiplier` values for `TREATMENT` pin codes. If `engine:8000` is unreachable (e.g., Stages 1–2 or `streaming`-only profile), it logs a warning and gracefully falls back to `1.0x` multipliers instead of crashing or emitting DLQ errors. Active ad boosts realistically increase order conversion rate via diminishing-returns elasticity:
  $$\text{ad\_conversion\_lift} = 1 + 0.30 \cdot \ln(\text{budget\_multiplier})$$
  (e.g., a `2.0x` ad boost generates `+20.8%` incremental conversions on top of weather surge demand, enabling genuine Treatment vs. Control iROAS measurement in Doc 5).
* **Exact Causal Demand Equation:** Shared with `forecasting/backfill.py` via `shared/causal_demand.py` (see Doc 3 Section 3.1).

### 2.2.4 Production Ingestion Resilience & Graceful Shutdown
* **HTTP Timeouts & Backoff:** `weather_poller.py` and `pos_simulator.py` MUST enforce explicit `httpx` timeouts (`connect=5s`, `read=10s`), send a descriptive `User-Agent: GeoSurge-Poller/1.0`, and retry transient `429`/`5xx` upstream responses with exponential backoff + jitter (`1s, 2s, 4s`, max 3 retries) before routing failures to `dlq.ingestion.errors`.
* **Graceful `SIGTERM` Flushing:** All `ingestion/` daemons trap `SIGTERM`/`SIGINT`, exit polling loops cleanly, and invoke `producer.flush(timeout=10)` so container redeploys do not drop buffered Kafka messages.

### 2.2.5 Plug-and-Play Commercial POS & Store-Capacity Connectors (`shared/pos_adapters.py`)
To onboard real quick-commerce brands, cloud kitchens, and D2C stores without requiring them to run custom Kafka producers:
* **Webhook Normalization (`shared/pos_adapters.py`):** Exposes stateless normalizers (`native`, `shopify`, `petpooja`, `urbanpiper`) invoked by `POST /api/v1/ingest/orders` in `engine/routers/ingest.py`. Each adapter maps vendor webhook fields (shipping postal code, line-item categories, order total in INR, timestamp) into the frozen `shared.schemas.OrderEvent` contract (`is_simulated = false`), attaches the pin's `city_id` and `cohort`, and publishes directly to Kafka `orders.pos.stream` (or upserts directly into `olap_hot_orders_minute` in `cloud_lite` mode).
* **Live Store-Capacity & Rider-ETA Feed:** Dark-store ops or OMS webhooks post live capacity telemetry (`live_capacity_utilization_pct`, `live_rider_eta_min`, `is_store_unserviceable`) via `POST /api/v1/ingest/store-capacity`. When no external OMS feed is connected, `engine/` automatically derives live utilization from ClickHouse `hot_orders_minute` (`(hot_orders_15m * 4) / dark_store_capacity_hr * 100`).

---

## 2.3 Apache Kafka 4.4.0 (KRaft) Topics & Schemas

Broker internal address: `kafka:9092` (host `localhost:29092`). Created idempotently at startup by `infra/kafka/init_topics.sh`.

| Topic Name | Partitions | Partition Key | Retention | Logical Spark Checkpoints / Readers |
| :--- | :---: | :--- | :---: | :--- |
| `weather.raw.hourly` | 6 | `pin_code` | 7 days | `bronze-weather` (`spark_checkpoints` volume; Spark does not commit Kafka broker offsets) |
| `events.local.feed` | 3 | `city_id` | 30 days | `bronze-events` (`spark_checkpoints` volume) |
| `orders.pos.stream` | 6 | `pin_code` | 7 days | `bronze-orders`, `hot-clickhouse` (`spark_checkpoints` volume) |
| `dlq.ingestion.errors` | 3 | `source_topic` | 14 days | Manual / Health monitor |

### Frozen JSON Payload Contracts (`shared/schemas.py`)

#### `weather.raw.hourly`
```json
{
  "event_id": "uuid4-string",
  "event_ts_utc": "2026-11-25T14:00:00Z",
  "ingested_at_utc": "2026-11-25T14:01:05Z",
  "pin_code": "400053",
  "city_id": "BOM",
  "temp_c": 27.4,
  "apparent_temp_c": 31.2,
  "precip_mm": 18.6,
  "rain_mm": 18.6,
  "humidity_pct": 89.0,
  "wind_kmh": 24.5,
  "weather_code": 65,
  "pm25_ugm3": 42.1,
  "us_aqi": 117,
  "is_forecast": false,
  "forecast_issued_at_utc": null,
  "source": "open-meteo"
}
```

#### `events.local.feed`
*(Set `"pin_code": null` when `"is_city_wide": true`; provide `"pin_code"` only for pin-targeted events.)*
```json
{
  "event_id": "uuid4-string",
  "event_ts_utc": "2026-11-25T14:00:00Z",
  "pin_code": null,
  "city_id": "BOM",
  "event_category": "CRICKET_MATCH",
  "event_name": "MI vs CSK Evening T20",
  "intensity_score": 0.85,
  "starts_at_utc": "2026-11-25T14:00:00Z",
  "ends_at_utc": "2026-11-25T17:30:00Z",
  "is_city_wide": true
}
```

#### `orders.pos.stream`
```json
{
  "order_id": "ord-uuid4",
  "event_ts_utc": "2026-11-25T14:03:12Z",
  "pin_code": "400053",
  "city_id": "BOM",
  "cohort": "TREATMENT",
  "sku_category": "HOT_FOOD_BEVERAGE",
  "order_value_inr": 485.0,
  "item_count": 3,
  "active_ad_multiplier": 1.6,
  "is_simulated": true
}
```

#### `dlq.ingestion.errors`
```json
{
  "error_id": "uuid4-string",
  "failed_at_utc": "2026-11-25T14:01:10Z",
  "source_topic": "weather.raw.hourly",
  "producer_service": "weather_poller",
  "error_type": "ValidationError",
  "error_message": "precip_mm must be >= 0",
  "raw_payload": "{...}"
}
```

---

## 2.4 PySpark 4.1.4 Three-Job Architecture (`lakehouse/`)

Runtime image: `apache/spark:4.1.4-python3`
Maven Packages (Guardrail #6):
`org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0,org.apache.iceberg:iceberg-aws-bundle:1.12.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4`

Common Spark/Iceberg configuration (`lakehouse/spark_session.py`):
```python
spark = (
    SparkSession.builder
    .appName(app_name)
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.geosurge_lake", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.geosurge_lake.type", "rest")
    .config("spark.sql.catalog.geosurge_lake.uri", os.getenv("ICEBERG_REST_URI", "http://iceberg-rest:8181"))
    .config("spark.sql.catalog.geosurge_lake.warehouse", "s3://geosurge-warehouse/")
    .config("spark.sql.catalog.geosurge_lake.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    .config("spark.sql.catalog.geosurge_lake.s3.endpoint", os.getenv("S3_ENDPOINT", "http://seaweedfs-s3:8333"))
    .config("spark.sql.catalog.geosurge_lake.s3.region", os.getenv("AWS_REGION", "us-east-1"))
    .config("spark.sql.catalog.geosurge_lake.s3.access-key-id", os.getenv("AWS_ACCESS_KEY_ID", "geosurge_admin"))
    .config("spark.sql.catalog.geosurge_lake.s3.secret-access-key", os.getenv("AWS_SECRET_ACCESS_KEY", "geosurge_secret_key"))
    .config("spark.sql.catalog.geosurge_lake.s3.path-style-access", "true")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
```

### Job 1: `lakehouse/stream_kafka_to_bronze.py` (Continuous Micro-Batch)
* Reads `weather.raw.hourly`, `events.local.feed`, and `orders.pos.stream` as **three independent Structured Streaming queries** inside one Spark driver (`trigger(processingTime="15 seconds")`).
* Parses JSON schema cleanly, preserves `raw_json` string column for full audit replay, adds `ingested_at_utc`, and appends to `geosurge_lake.bronze.*`.
* Checkpoints stored in `file:///var/lib/spark-checkpoints/bronze/{stream_name}/` (named volume `spark_checkpoints` for atomic POSIX renames, avoiding SeaweedFS S3 directory-marker conflicts on Spark 4.1 `verifyNewCheckpointDirectory`).

### Job 2: `lakehouse/stream_hot_actuals_to_clickhouse.py` (Hot Path `< 10s`)
* Reads `orders.pos.stream` with a **1-minute tumbling window** (`withWatermark("event_ts_utc", "2 minutes")`) in `outputMode("update")` grouped by `(pin_code, city_id, cohort, window_start_utc)` (`trigger(processingTime="5 seconds")`).
* Uses `foreachBatch` + `clickhouse-connect` to upsert cumulative minute totals (`updated_at_utc = now()`) into ClickHouse `geosurge_olap.hot_orders_minute` (`ReplacingMergeTree(updated_at_utc)`), ensuring `< 10s` visibility with zero double-counting.

### Job 3: `lakehouse/batch_medallion_silver_gold.py` (Hourly Incremental `MERGE INTO`)
* Invoked hourly by Airflow 3.4.0 (`dag_hourly_medallion_and_score.py`) or manually via CLI `--lookback-hours 6` (output write window; reads `lookback_hours + 168` hours of Silver history to compute 24h/168h lags and 7-day rolling features).
* **Bronze → Silver (`geosurge_lake.silver.spatiotemporal_hourly`):**
  1. Builds a complete `(30 pins × hourly_utc)` spatio-temporal spine from `shared/pincodes.json` so quiet hours with 0 orders are preserved (`COALESCE(order_count, 0)`).
  2. Filters `bronze.weather_raw` to `is_forecast = false` (actual observations; `is_forecast = true` rows are read directly by `score.py --horizon-hours 24`) and deduplicates per `(pin_code, hour_utc)` keeping latest `ingested_at_utc`.
  3. Aggregates POS orders per `(pin_code, hour_utc)` (`order_count`, `gmv_inr`, `avg_order_value_inr`, `avg_active_multiplier`).
  4. Left-joins active local events where `((e.is_city_wide AND e.city_id = s.city_id) OR (NOT e.is_city_wide AND e.pin_code = s.pin_code)) AND s.hour_utc >= e.starts_at_utc AND s.hour_utc < e.ends_at_utc` (`MAX(intensity_score)`).
  5. Executes Iceberg `MERGE INTO geosurge_lake.silver.spatiotemporal_hourly` keyed on `(pin_code, hour_utc)`.
* **Silver → Gold (`geosurge_lake.gold.hourly_demand_features`):**
  1. Joins `baseline_hourly_orders` from `shared/pincodes.json`, reads `lookback_hours + 168` hours of Silver, and computes rolling 3h/6h precipitation deltas, 2h temperature drop rate, 7d city temperature anomaly, strictly known horizon-safe lag orders (`t-24h`, `t-168h`), and IST cyclical time encodings (`Asia/Kolkata`).
  2. Executes `MERGE INTO geosurge_lake.gold.hourly_demand_features` for the target `lookback_hours` window keyed on `(pin_code, hour_utc)`.
  3. Syncs latest hourly actuals into ClickHouse `geosurge_olap.hourly_actuals` (`ReplacingMergeTree`, never overwriting forecast or ad-spend columns in `hourly_actuals_vs_forecast`).

---

## 2.5 Apache Iceberg 1.12.0 Medallion DDL (`infra/iceberg/init_tables.sql`)

```sql
CREATE NAMESPACE IF NOT EXISTS geosurge_lake.bronze;
CREATE NAMESPACE IF NOT EXISTS geosurge_lake.silver;
CREATE NAMESPACE IF NOT EXISTS geosurge_lake.gold;

-- BRONZE: Immutable raw streams
CREATE TABLE IF NOT EXISTS geosurge_lake.bronze.weather_raw (
    event_id STRING,
    event_ts_utc TIMESTAMP,
    ingested_at_utc TIMESTAMP,
    pin_code STRING,
    city_id STRING,
    temp_c DOUBLE,
    apparent_temp_c DOUBLE,
    precip_mm DOUBLE,
    rain_mm DOUBLE,
    humidity_pct DOUBLE,
    wind_kmh DOUBLE,
    weather_code INT,
    pm25_ugm3 DOUBLE,
    us_aqi INT,
    is_forecast BOOLEAN,
    forecast_issued_at_utc TIMESTAMP,
    source STRING,
    raw_json STRING
) USING iceberg
PARTITIONED BY (days(event_ts_utc), city_id)
TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd');

CREATE TABLE IF NOT EXISTS geosurge_lake.bronze.events_raw (
    event_id STRING,
    event_ts_utc TIMESTAMP,
    ingested_at_utc TIMESTAMP,
    pin_code STRING,
    city_id STRING,
    event_category STRING,
    event_name STRING,
    intensity_score DOUBLE,
    starts_at_utc TIMESTAMP,
    ends_at_utc TIMESTAMP,
    is_city_wide BOOLEAN,
    raw_json STRING
) USING iceberg
PARTITIONED BY (months(event_ts_utc), city_id)
TBLPROPERTIES ('format-version'='2');

CREATE TABLE IF NOT EXISTS geosurge_lake.bronze.pos_orders (
    order_id STRING,
    event_ts_utc TIMESTAMP,
    ingested_at_utc TIMESTAMP,
    pin_code STRING,
    city_id STRING,
    cohort STRING,
    sku_category STRING,
    order_value_inr DOUBLE,
    item_count INT,
    active_ad_multiplier DOUBLE,
    is_simulated BOOLEAN,
    raw_json STRING
) USING iceberg
PARTITIONED BY (days(event_ts_utc), city_id)
TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd');

-- SILVER: Deduplicated, hourly conformed spatio-temporal spine
CREATE TABLE IF NOT EXISTS geosurge_lake.silver.spatiotemporal_hourly (
    pin_code STRING,
    city_id STRING,
    cohort STRING,
    hour_utc TIMESTAMP,
    temp_c DOUBLE,
    apparent_temp_c DOUBLE,
    precip_mm DOUBLE,
    humidity_pct DOUBLE,
    wind_kmh DOUBLE,
    pm25_ugm3 DOUBLE,
    us_aqi INT,
    event_intensity DOUBLE,
    primary_event_category STRING,
    order_count INT,
    gmv_inr DOUBLE,
    avg_order_value_inr DOUBLE,
    avg_active_multiplier DOUBLE,
    updated_at_utc TIMESTAMP
) USING iceberg
PARTITIONED BY (days(hour_utc), city_id)
TBLPROPERTIES ('format-version'='2');

-- GOLD: ML-ready 30-feature matrix
CREATE TABLE IF NOT EXISTS geosurge_lake.gold.hourly_demand_features (
    pin_code STRING,
    city_id STRING,
    cohort STRING,
    hour_utc TIMESTAMP,
    ist_hour INT,
    ist_dow INT,
    hour_sin DOUBLE,
    hour_cos DOUBLE,
    dow_sin DOUBLE,
    dow_cos DOUBLE,
    is_weekend INT,
    is_meal_peak INT,
    temp_c DOUBLE,
    apparent_temp_c DOUBLE,
    temp_delta_2h DOUBLE,
    temp_anomaly_city_c DOUBLE,
    precip_mm DOUBLE,
    precip_rolling_3h DOUBLE,
    precip_rolling_6h DOUBLE,
    precip_delta_1h DOUBLE,
    is_heavy_rain INT,
    humidity_pct DOUBLE,
    wind_kmh DOUBLE,
    pm25_ugm3 DOUBLE,
    us_aqi INT,
    is_severe_aqi INT,
    event_intensity DOUBLE,
    is_cricket_window INT,
    is_festival_day INT,
    orders_lag_24h DOUBLE,
    orders_lag_168h DOUBLE,
    orders_rolling_std_24h DOUBLE,
    baseline_hourly_orders DOUBLE,
    target_order_count DOUBLE,
    updated_at_utc TIMESTAMP
) USING iceberg
PARTITIONED BY (days(hour_utc), city_id)
TBLPROPERTIES ('format-version'='2');

-- GOLD PREDICTIONS: Immutable scored history in Lakehouse
CREATE TABLE IF NOT EXISTS geosurge_lake.gold.demand_predictions (
    pin_code STRING,
    city_id STRING,
    cohort STRING,
    forecast_hour_utc TIMESTAMP,
    predicted_orders DOUBLE,
    counterfactual_baseline_orders DOUBLE,
    exogenous_lift_pct DOUBLE,
    spike_score DOUBLE,
    recommended_multiplier DOUBLE,
    primary_driver STRING,
    primary_driver_category STRING,
    top_drivers_json STRING,
    scoring_mode STRING,
    model_version STRING,
    scored_at_utc TIMESTAMP
) USING iceberg
PARTITIONED BY (days(forecast_hour_utc), city_id)
TBLPROPERTIES ('format-version'='2');
```

---

## 2.6 ClickHouse OLAP Serving Layer (`infra/clickhouse/01_init_olap.sql`)

Database: `geosurge_olap`. Optimized for `< 50 ms` dashboard and rule-engine queries. *(All `SELECT` queries against `ReplacingMergeTree` tables MUST use `FINAL` or `argMax` to avoid reading pre-merge duplicates.)*

```sql
CREATE DATABASE IF NOT EXISTS geosurge_olap;

-- 1. Hot-path live POS velocity (< 10s latency, deduplicated via ReplacingMergeTree)
CREATE TABLE IF NOT EXISTS geosurge_olap.hot_orders_minute (
    city_id LowCardinality(String),
    pin_code LowCardinality(String),
    cohort LowCardinality(String),
    minute_utc DateTime('UTC'),
    order_count UInt32,
    gmv_inr Float64,
    avg_active_multiplier Float32,
    updated_at_utc DateTime('UTC')
) ENGINE = ReplacingMergeTree(updated_at_utc)
PARTITION BY toYYYYMM(minute_utc)
ORDER BY (city_id, pin_code, cohort, minute_utc)
TTL minute_utc + INTERVAL 14 DAY;

-- 2. Frozen Integration Contract #1: Merged Squad writes -> Backend reads
CREATE TABLE IF NOT EXISTS geosurge_olap.gold_demand_scores (
    city_id LowCardinality(String),
    pin_code LowCardinality(String),
    zone_name String,
    lat Float64,
    lon Float64,
    cohort LowCardinality(String),
    forecast_hour_utc DateTime('UTC'),
    temp_c Float32,
    precip_mm Float32,
    us_aqi UInt16,
    event_intensity Float32,
    predicted_orders Float32,
    counterfactual_baseline_orders Float32,
    exogenous_lift_pct Float32,
    spike_score Float32,
    recommended_multiplier Float32,
    primary_driver LowCardinality(String),
    primary_driver_category LowCardinality(String),
    top_drivers_json String,
    scoring_mode LowCardinality(String),
    model_version LowCardinality(String),
    scored_at_utc DateTime('UTC')
) ENGINE = ReplacingMergeTree(scored_at_utc)
PARTITION BY toYYYYMM(forecast_hour_utc)
ORDER BY (city_id, pin_code, forecast_hour_utc);

-- 3a. Hourly actual orders & GMV synced from Silver Lakehouse
CREATE TABLE IF NOT EXISTS geosurge_olap.hourly_actuals (
    city_id LowCardinality(String),
    pin_code LowCardinality(String),
    cohort LowCardinality(String),
    hour_utc DateTime('UTC'),
    actual_orders UInt32,
    actual_gmv_inr Float64,
    avg_active_multiplier Float32,
    updated_at_utc DateTime('UTC')
) ENGINE = ReplacingMergeTree(updated_at_utc)
PARTITION BY toYYYYMM(hour_utc)
ORDER BY (city_id, cohort, pin_code, hour_utc);

-- 3b. Hourly incremental ad spend written by engine/ (prevents actuals sync from wiping spend)
CREATE TABLE IF NOT EXISTS geosurge_olap.hourly_ad_spend (
    city_id LowCardinality(String),
    pin_code LowCardinality(String),
    cohort LowCardinality(String),
    hour_utc DateTime('UTC'),
    ad_spend_inr Float64,
    active_multiplier Float32,
    updated_at_utc DateTime('UTC')
) ENGINE = ReplacingMergeTree(updated_at_utc)
PARTITION BY toYYYYMM(hour_utc)
ORDER BY (city_id, cohort, pin_code, hour_utc);

-- 3c. Unified View for model drift & Geo-Holdout iROAS
CREATE OR REPLACE VIEW geosurge_olap.hourly_actuals_vs_forecast AS
SELECT
    a.city_id AS city_id,
    a.pin_code AS pin_code,
    a.cohort AS cohort,
    a.hour_utc AS hour_utc,
    a.actual_orders AS actual_orders,
    a.actual_gmv_inr AS actual_gmv_inr,
    f.predicted_orders AS predicted_orders,
    f.counterfactual_baseline_orders AS counterfactual_baseline_orders,
    f.spike_score AS spike_score,
    coalesce(s.ad_spend_inr, 0.0) AS ad_spend_inr,
    coalesce(s.active_multiplier, a.avg_active_multiplier, 1.0) AS active_multiplier,
    greatest(a.updated_at_utc, coalesce(s.updated_at_utc, a.updated_at_utc)) AS updated_at_utc
FROM geosurge_olap.hourly_actuals AS a FINAL
LEFT JOIN geosurge_olap.gold_demand_scores AS f FINAL
    ON a.city_id = f.city_id AND a.pin_code = f.pin_code AND a.hour_utc = f.forecast_hour_utc
LEFT JOIN geosurge_olap.hourly_ad_spend AS s FINAL
    ON a.city_id = s.city_id AND a.pin_code = s.pin_code AND a.hour_utc = s.hour_utc;
```
