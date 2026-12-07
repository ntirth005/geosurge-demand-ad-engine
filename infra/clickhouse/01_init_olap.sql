-- ==============================================================================
-- GeoSurge ClickHouse OLAP Serving Layer (Doc 2 Section 2.6)
-- All SELECT queries against ReplacingMergeTree tables MUST use FINAL or argMax.
-- ==============================================================================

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

-- 1b. Hot-path 7-pillar (+ future auto-discovered `signals.*`) live serving table (< 10s latency)
CREATE TABLE IF NOT EXISTS geosurge_olap.live_pillar_signals (
    schema_version LowCardinality(String),
    event_id String,
    event_ts_utc DateTime('UTC'),
    ingested_at_utc DateTime('UTC'),
    expires_at_utc DateTime('UTC'),
    half_life_minutes UInt32,
    connector_name LowCardinality(String),
    kafka_topic LowCardinality(String),
    signal_pillar LowCardinality(String),
    event_key String,
    city_id LowCardinality(String),
    pin_code LowCardinality(String),
    data_source LowCardinality(String),
    source_tag LowCardinality(String),
    severity_score Float32,
    numeric_value Float64,
    numeric_unit LowCardinality(String),
    headline_summary String,
    affected_sections_json String,
    section_deltas_json String,
    confidence Float32,
    raw_json String
) ENGINE = ReplacingMergeTree(ingested_at_utc)
PARTITION BY toYYYYMM(ingested_at_utc)
ORDER BY (city_id, pin_code, signal_pillar, event_key)
TTL ingested_at_utc + INTERVAL 14 DAY;

-- 2. Frozen Integration Contract #1: Forecasting writes -> Backend reads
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
