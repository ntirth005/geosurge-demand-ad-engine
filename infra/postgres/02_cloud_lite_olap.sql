-- ==============================================================================
-- GeoSurge Cloud-Lite PostgreSQL Analytical Mirror (Doc 4 Section 4.6)
-- Used when ANALYTICS_BACKEND=postgres (DEPLOYMENT_MODE=cloud_lite).
-- Mirrors ClickHouse geosurge_olap tables so FastAPI analytics_repo.py runs
-- identically with zero ClickHouse/Kafka/Spark dependencies.
-- ==============================================================================

CREATE TABLE IF NOT EXISTS olap_gold_demand_scores (
    city_id VARCHAR(8) NOT NULL,
    pin_code VARCHAR(10) NOT NULL,
    zone_name VARCHAR(80) NOT NULL,
    lat DOUBLE PRECISION NOT NULL,
    lon DOUBLE PRECISION NOT NULL,
    cohort VARCHAR(16) NOT NULL,
    forecast_hour_utc TIMESTAMPTZ NOT NULL,
    temp_c REAL NOT NULL,
    precip_mm REAL NOT NULL,
    us_aqi INT NOT NULL,
    event_intensity REAL NOT NULL,
    predicted_orders REAL NOT NULL,
    counterfactual_baseline_orders REAL NOT NULL,
    exogenous_lift_pct REAL NOT NULL,
    spike_score REAL NOT NULL,
    recommended_multiplier REAL NOT NULL,
    primary_driver VARCHAR(120) NOT NULL,
    primary_driver_category VARCHAR(16) NOT NULL,
    top_drivers_json TEXT NOT NULL,
    scoring_mode VARCHAR(32) NOT NULL,
    model_version VARCHAR(64) NOT NULL,
    scored_at_utc TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (city_id, pin_code, forecast_hour_utc)
);

CREATE INDEX IF NOT EXISTS idx_olap_gold_scores_hour
    ON olap_gold_demand_scores (forecast_hour_utc DESC, city_id, pin_code);

CREATE TABLE IF NOT EXISTS olap_hot_orders_minute (
    city_id VARCHAR(8) NOT NULL,
    pin_code VARCHAR(10) NOT NULL,
    cohort VARCHAR(16) NOT NULL,
    minute_utc TIMESTAMPTZ NOT NULL,
    order_count INT NOT NULL,
    gmv_inr DOUBLE PRECISION NOT NULL,
    avg_active_multiplier REAL NOT NULL DEFAULT 1.0,
    updated_at_utc TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (city_id, pin_code, cohort, minute_utc)
);

CREATE TABLE IF NOT EXISTS olap_hourly_actuals (
    city_id VARCHAR(8) NOT NULL,
    pin_code VARCHAR(10) NOT NULL,
    cohort VARCHAR(16) NOT NULL,
    hour_utc TIMESTAMPTZ NOT NULL,
    actual_orders INT NOT NULL,
    actual_gmv_inr DOUBLE PRECISION NOT NULL,
    avg_active_multiplier REAL NOT NULL DEFAULT 1.0,
    updated_at_utc TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (city_id, cohort, pin_code, hour_utc)
);

CREATE TABLE IF NOT EXISTS olap_hourly_ad_spend (
    city_id VARCHAR(8) NOT NULL,
    pin_code VARCHAR(10) NOT NULL,
    cohort VARCHAR(16) NOT NULL,
    hour_utc TIMESTAMPTZ NOT NULL,
    ad_spend_inr DOUBLE PRECISION NOT NULL,
    active_multiplier REAL NOT NULL DEFAULT 1.0,
    updated_at_utc TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (city_id, cohort, pin_code, hour_utc)
);
