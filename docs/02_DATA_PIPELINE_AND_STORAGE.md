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

## 2.2 Isolated Micro-Connector Fleet (`ingestion/`)

In production data platforms, each external or operational feed runs in its **own fault-isolated container** so a slow RSS scraper or rate-limited third-party API cannot starve mission-critical POS or weather ingestion. GeoSurge builds a single shared Python image (`geosurge-connectors:latest` from `ingestion/Dockerfile`) and launches **11 isolated containers** via Compose anchor `x-connector-base` (`192m` RAM cap, `0.25` CPU cap, `connector_main.py --connector <name>`), each running a real Docker `HEALTHCHECK` against `/tmp/connector.healthy` (`BaseSignalConnector.write_health_heartbeat()`).

| # | Container Name | CLI `--connector` | Target Kafka Topic(s) | Provenance Tag | Cadence |
| :-: | :--- | :--- | :--- | :--- | :---: |
| 1 | `geosurge-connector-weather` | `weather` | `weather.raw.hourly` + `signals.weather.momentum` | `LIVE_WEB` | 15m |
| 2 | `geosurge-connector-events` | `events` | `events.local.feed` | `CALENDAR_GEO` | 60m |
| 3 | `geosurge-connector-pos` | `pos` | `orders.pos.stream` | `CAUSAL_SYNTHETIC` | 5s |
| 4 | `geosurge-connector-sports` | `sports` | `signals.sports.schedule` + `events.local.feed` | `CALENDAR_GEO` / `LIVE_WEB` | 30m |
| 5 | `geosurge-connector-traffic` | `traffic` | `signals.road.traffic` | `LIVE_WEB` / `CAUSAL_SYNTHETIC` | 5m |
| 6 | `geosurge-connector-wms` | `wms` | `signals.wms.inventory` | `LIVE_DOCKER_OPS` / `CAUSAL_SYNTHETIC` | 2m |
| 7 | `geosurge-connector-clickstream` | `clickstream` | `signals.app.clickstream` | `LIVE_DOCKER_OPS` / `CAUSAL_SYNTHETIC` | 30s |
| 8 | `geosurge-connector-nearby-pois` | `nearby-pois` | `signals.nearby.pois` | `LIVE_WEB` / `CALENDAR_GEO` | 60m |
| 9 | `geosurge-connector-civic-news` | `civic-news` | `signals.disruptions.news` | `LIVE_WEB` (Google News RSS) | 10m |
| 10 | `geosurge-connector-search-trends` | `search-trends` | `signals.search.trends` | `LIVE_WEB` (Google Trends RSS) | 20m |
| 11 | `geosurge-connector-market-pulse` | `market-pulse` | `signals.market.competition` | `CAUSAL_SYNTHETIC` | 10m |

### 2.2.1 Batched Open-Meteo Weather, AQI & 7-Day Momentum (`ingestion/weather_poller.py`)
* **Quota Discipline (Guardrail #4):** Passes all 30 coordinates in **1 Weather HTTP call + 1 Air Quality HTTP call every 15 minutes** (`past_days=7&forecast_days=2`).
* **Dual Emission:** Emits current + 48h forecast observations to `weather.raw.hourly` **and** computes 7-day temperature/rain momentum anomalies (`SignalEnvelope` v1.0) published to `signals.weather.momentum` (`Pillar 1`).

### 2.2.2 Three New Real-Time Pillar Connectors (`BaseSignalConnector`)
All new connectors inherit `ingestion/base_connector.py` (`BaseSignalConnector`), which standardizes `SIGTERM`/`SIGINT` shutdown, Kafka flushing, DLQ fallback, and `/tmp/connector.healthy` heartbeat updates:
* **`ingestion/civic_news_connector.py` (`Pillar 2 — LIVE_WEB`):** Fetches live city-scoped Google News RSS feeds for Bengaluru, Mumbai, and Delhi NCR, classifies waterlogging, traffic jam, metro outage, power cut, and health/dengue headlines, deduplicates via `BoundedSeenCache` (FIFO eviction), and publishes `SignalEnvelope` events to `signals.disruptions.news`.
* **`ingestion/search_trends_connector.py` (`Pillar 3 — LIVE_WEB`):** Fetches India Google Trends RSS (`trends.google.com/trending/rss?geo=IN`), matches high-intent quick-commerce terms (cricket, monsoon, gifting, electrolytes, OTC wellness), and emits `SignalEnvelope` events to `signals.search.trends`.
* **`ingestion/market_pulse_connector.py` (`Pillar 4 — CAUSAL_SYNTHETIC`):** Models weather-coupled competitor ETA inflation and dark-store supply/pricing pressure into `signals.market.competition` (honestly tagged `CAUSAL_SYNTHETIC` because Blinkit/Zepto/Instamart competitor ETAs have no public API).

### 2.2.3 Core Events, Causal POS & Commercial Webhook Adapters
* **`ingestion/events_feeder.py`:** Publishes Indian festivals and cricket windows (`shared/events_calendar_2026.json`) into `events.local.feed`.
* **`ingestion/pos_simulator.py`:** Emits closed-loop causal POS orders every 5s into `orders.pos.stream`, reading `GET http://engine:8000/internal/active-boosts` with diminishing-returns elasticity $\text{ad\_conversion\_lift} = 1 + 0.30 \cdot \ln(\text{budget\_multiplier})$.
* **Plug-and-Play Commercial Webhooks (`shared/pos_adapters.py`):** Stateless normalizers (`native`, `shopify`, `petpooja`, `urbanpiper`) on `POST /api/v1/ingest/orders`, plus `POST /api/v1/ingest/store-capacity`, `/wms-inventory`, and `/clickstream`.

---

## 2.3 Apache Kafka 4.4.0 (KRaft) — 13 Topics & Canonical `SignalEnvelope` v1.0

Broker internal address: `kafka:9092` (host `localhost:29092`). Created idempotently at startup by `infra/kafka/init_topics.sh`.

| # | Topic Name | Partitions | Partition Key | Retention | Readers / Checkpoints |
| :-: | :--- | :---: | :--- | :---: | :--- |
| 1 | `weather.raw.hourly` | 6 | `pin_code` | 7 days | `bronze-weather` |
| 2 | `events.local.feed` | 3 | `city_id` | 30 days | `bronze-events` |
| 3 | `orders.pos.stream` | 6 | `pin_code` | 7 days | `bronze-orders`, `hot-clickhouse` |
| 4 | `dlq.ingestion.errors` | 3 | `source_topic` | 14 days | Ops / Health monitor |
| 5 | `signals.sports.schedule` | 3 | `city_id` | 7 days | `bronze-signals-all` + `hot-signals-clickhouse` (`signals.*`) |
| 6 | `signals.road.traffic` | 6 | `pin_code` | 3 days | `bronze-signals-all` + `hot-signals-clickhouse` (`signals.*`) |
| 7 | `signals.wms.inventory` | 6 | `pin_code` | 3 days | `bronze-signals-all` + `hot-signals-clickhouse` (`signals.*`) |
| 8 | `signals.app.clickstream` | 6 | `pin_code` | 3 days | `bronze-signals-all` + `hot-signals-clickhouse` (`signals.*`) |
| 9 | `signals.nearby.pois` | 3 | `city_id` | 14 days | `bronze-signals-all` + `hot-signals-clickhouse` (`signals.*`) |
| 10 | `signals.weather.momentum` | 6 | `pin_code` | 7 days | `bronze-signals-all` + `hot-signals-clickhouse` (`signals.*`) |
| 11 | `signals.disruptions.news` | 3 | `city_id` | 7 days | `bronze-signals-all` + `hot-signals-clickhouse` (`signals.*`) |
| 12 | `signals.search.trends` | 3 | `city_id` | 7 days | `bronze-signals-all` + `hot-signals-clickhouse` (`signals.*`) |
| 13 | `signals.market.competition` | 6 | `pin_code` | 7 days | `bronze-signals-all` + `hot-signals-clickhouse` (`signals.*`) |

### Canonical `SignalEnvelope` v1.0 (`shared/signal_envelope.py`)
Every `signals.*` topic carries a uniform JSON envelope with explicit provenance, half-life time decay, and uppercase `CANONICAL_SECTIONS` deltas (`effective_delta = delta * 0.5 ** (age_minutes / half_life_minutes)`):

```json
{
  "schema_version": "1.0",
  "event_id": "sig-uuid4",
  "event_ts_utc": "2026-12-07T14:05:00Z",
  "ingested_at_utc": "2026-12-07T14:05:01Z",
  "signal_pillar": "civic_disruptions",
  "source_name": "google_news_rss",
  "source_tag": "LIVE_WEB",
  "city_id": "BOM",
  "pin_code": null,
  "headline": "Waterlogging reported across Western Suburbs after intense shower",
  "severity": 0.82,
  "half_life_minutes": 90,
  "section_deltas": {
    "RAINWEAR_UMBRELLA": 14.0,
    "HOT_FOOD_BEVERAGE": 11.5,
    "GROCERY_ESSENTIALS": 8.0
  },
  "raw_payload": { "link": "https://news.google.com/..." }
}
```

### Frozen Core JSON Payload Contracts (`shared/schemas.py`)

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

### Job 1: `lakehouse/stream_kafka_to_bronze.py` (Continuous Micro-Batch — `spark-bronze`, `:4040`)
* Runs **four independent Structured Streaming queries** inside the `spark-bronze` driver (`trigger(processingTime="15 seconds")`):
  1. `bronze-weather` (`weather.raw.hourly` → `geosurge_lake.bronze.weather_raw`)
  2. `bronze-events` (`events.local.feed` → `geosurge_lake.bronze.events_raw`)
  3. `bronze-orders` (`orders.pos.stream` → `geosurge_lake.bronze.pos_orders`)
  4. **`bronze-signals-all` (`subscribePattern="signals\\..*"` → `geosurge_lake.bronze.signal_events_raw`)** — automatically ingests all 9 current `signals.*` topics and any future plugin topic without code changes.
* Preserves `raw_json` for audit replay; checkpoints stored in `file:///var/lib/spark-checkpoints/bronze/{stream_name}/`.

### Job 2: `lakehouse/stream_hot_signals_to_clickhouse.py` (Unified Hot Path `< 10s` — `spark-hot-olap`, `:4041`)
* Replaces the single-stream legacy runner inside a dedicated `spark-hot-olap` JVM (`1280m` cap) with **two parallel Structured Streaming queries**:
  1. **POS Velocity (`5s` micro-batch):** `orders.pos.stream` tumbling 1-minute watermark window → ClickHouse `geosurge_olap.hot_orders_minute` (`ReplacingMergeTree(updated_at_utc)`).
  2. **Live Pillar Signals (`10s` micro-batch):** `subscribePattern="signals\\..*"` → normalized via `normalize_signal_row_for_clickhouse()` (preserving valid `SignalEnvelope` v1.0 rows and adapting legacy payloads into canonical uppercase section deltas) → ClickHouse `geosurge_olap.live_pillar_signals` (`ReplacingMergeTree(ingested_at_utc)`).
  *(Legacy `lakehouse/stream_hot_actuals_to_clickhouse.py` remains preserved for backwards compatibility.)*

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

-- BRONZE SIGNALS: Unified auto-discovered landing table for all `signals.*` topics
CREATE TABLE IF NOT EXISTS geosurge_lake.bronze.signal_events_raw (
    event_id STRING,
    schema_version STRING,
    event_ts_utc TIMESTAMP,
    ingested_at_utc TIMESTAMP,
    kafka_topic STRING,
    signal_pillar STRING,
    source_name STRING,
    source_tag STRING,
    city_id STRING,
    pin_code STRING,
    headline STRING,
    severity DOUBLE,
    half_life_minutes INT,
    section_deltas_json STRING,
    raw_json STRING
) USING iceberg
PARTITIONED BY (days(event_ts_utc), signal_pillar)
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
-- 4. Unified Hot Pillar Signals (10s Spark micro-batch from `signals.*`, 14-day TTL)
CREATE TABLE IF NOT EXISTS geosurge_olap.live_pillar_signals (
    event_id String,
    schema_version LowCardinality(String),
    event_ts_utc DateTime('UTC'),
    ingested_at_utc DateTime('UTC'),
    kafka_topic LowCardinality(String),
    signal_pillar LowCardinality(String),
    source_name LowCardinality(String),
    source_tag LowCardinality(String),
    city_id LowCardinality(String),
    pin_code LowCardinality(String),
    headline String,
    severity Float32,
    half_life_minutes UInt16,
    section_deltas_json String
) ENGINE = ReplacingMergeTree(ingested_at_utc)
PARTITION BY toYYYYMM(event_ts_utc)
ORDER BY (city_id, pin_code, signal_pillar, event_ts_utc, event_id)
TTL event_ts_utc + INTERVAL 14 DAY;
```

---

## 2.7 Zero-Touch Extensibility: Add Source #12 in 3 Steps

Because `spark-bronze`, `spark-hot-olap`, `score_seven_pillar_signals()`, and the Command Center waterfall all auto-discover unknown `signal_pillar` values from `signals.*` topics, onboarding a brand-new external feed (for example, `flight_delays`) requires **zero changes** to Spark, Iceberg, ClickHouse, FastAPI, or React:

1. **Write a ~40-line Connector (`ingestion/flight_delay_connector.py`):** Subclass `BaseSignalConnector`, fetch your feed, wrap items with `build_signal_envelope(signal_pillar="flight_delays", source_tag="LIVE_WEB", section_deltas={"HOT_FOOD_BEVERAGE": 12.0, "ELECTRONICS_ACCESSORIES": 10.0}, ...)`, and publish to topic `signals.travel.flights`.
2. **Register the CLI Name (`ingestion/connector_main.py` & `shared/signal_envelope.py`):** Add `"flight-delays"` to `CONNECTOR_DISPATCH` and `CONNECTOR_REGISTRY`, plus `signals.travel.flights` in `infra/kafka/init_topics.sh`.
3. **Add a 4-line Service Entry in `docker-compose.yml`:**
   ```yaml
   connector-flight-delays:
     <<: *connector-base
     container_name: geosurge-connector-flight-delays
     command: ["python", "-m", "ingestion.connector_main", "--connector", "flight-delays"]
   ```

Once started, `spark-bronze` and `spark-hot-olap` automatically discover `signals.travel.flights` via `subscribePattern="signals\\..*"`, ClickHouse serves it in `live_pillar_signals`, `score_seven_pillar_signals()` renders it dynamically as an `[Auto-Discovered]` waterfall bar, and the Command Center updates the winning section immediately.
