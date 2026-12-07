-- ==============================================================================
-- GeoSurge Apache Iceberg 1.12.0 Medallion Lakehouse DDL (Doc 2 Section 2.5)
-- Catalog: geosurge_lake (Iceberg REST + SeaweedFS S3 warehouse)
-- ==============================================================================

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

-- BRONZE UNIFIED SIGNALS: Auto-discovered `signals.*` Kafka topics (v1.0 SignalEnvelope + legacy streams)
CREATE TABLE IF NOT EXISTS geosurge_lake.bronze.signal_events_raw (
    schema_version STRING,
    event_id STRING,
    event_ts_utc TIMESTAMP,
    ingested_at_utc TIMESTAMP,
    expires_at_utc TIMESTAMP,
    half_life_minutes INT,
    connector_name STRING,
    kafka_topic STRING,
    signal_pillar STRING,
    event_key STRING,
    city_id STRING,
    pin_code STRING,
    data_source STRING,
    source_tag STRING,
    severity_score DOUBLE,
    numeric_value DOUBLE,
    numeric_unit STRING,
    headline_summary STRING,
    affected_sections_json STRING,
    section_deltas_json STRING,
    confidence DOUBLE,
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
