-- ==============================================================================
-- GeoSurge PostgreSQL 17 OLTP DDL & Deterministic 30-Pin / 60-Campaign Seed
-- Matches Doc 4 Section 4.2 (including Step 0.5 & Step 0.6 concurrency/FK fixes).
-- ==============================================================================

CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- 1. Stratified Geo-Holdout Master Assignment & Dark-Store Capacity (Seeded from shared/pincodes.json)
CREATE TABLE IF NOT EXISTS geo_holdout_assignments (
    pin_code VARCHAR(10) PRIMARY KEY,
    city_id VARCHAR(8) NOT NULL,
    zone_name VARCHAR(80) NOT NULL,
    cohort VARCHAR(16) NOT NULL CHECK (cohort IN ('TREATMENT', 'CONTROL')),
    daily_base_budget_inr NUMERIC(10,2) NOT NULL DEFAULT 5000.00,
    daily_cap_inr NUMERIC(10,2) NOT NULL DEFAULT 2500.00,
    dark_store_capacity_hr INT NOT NULL DEFAULT 380,
    max_capacity_utilization_pct NUMERIC(5,2) NOT NULL DEFAULT 85.00,
    max_rider_eta_min INT NOT NULL DEFAULT 35,
    spillover_pin_codes TEXT[] NOT NULL DEFAULT '{}',
    updated_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. User-Configured Ad-Trigger Hysteresis Rules (Driver/SKU Routing + Graduated Autonomy)
CREATE TABLE IF NOT EXISTS ad_rules (
    rule_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(120) NOT NULL,
    city_id VARCHAR(8) NOT NULL,
    pin_code VARCHAR(10),
    platform VARCHAR(16) NOT NULL CHECK (platform IN ('META', 'GOOGLE', 'BOTH')),
    driver_filter VARCHAR(16) NOT NULL DEFAULT 'ANY' CHECK (driver_filter IN ('ANY', 'RAIN', 'HEAT', 'AQI', 'EVENT')),
    target_sku_theme VARCHAR(48) NOT NULL DEFAULT 'GENERAL_SURGE',
    execution_mode VARCHAR(24) NOT NULL DEFAULT 'AUTONOMOUS' CHECK (execution_mode IN ('SHADOW', 'APPROVAL_REQUIRED', 'AUTONOMOUS')),
    approval_ttl_minutes INT NOT NULL DEFAULT 15 CHECK (approval_ttl_minutes BETWEEN 5 AND 60),
    trigger_threshold NUMERIC(5,2) NOT NULL CHECK (trigger_threshold BETWEEN 40 AND 99),
    reset_threshold NUMERIC(5,2) NOT NULL,
    cooldown_minutes INT NOT NULL DEFAULT 120 CHECK (cooldown_minutes >= 15),
    max_multiplier NUMERIC(4,2) NOT NULL DEFAULT 2.00 CHECK (max_multiplier BETWEEN 1.05 AND 2.50),
    priority INT NOT NULL DEFAULT 10,
    is_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_hysteresis_gap CHECK (reset_threshold <= trigger_threshold - 10)
);

-- 3. Live Hysteresis & Dark-Store Supply State Machine per Pin Code (Seeded with 30 IDLE rows at init)
CREATE TABLE IF NOT EXISTS pin_code_state (
    pin_code VARCHAR(10) PRIMARY KEY REFERENCES geo_holdout_assignments(pin_code),
    current_state VARCHAR(20) NOT NULL CHECK (current_state IN ('IDLE', 'BOOST_ACTIVE', 'COOLDOWN')),
    active_rule_id UUID REFERENCES ad_rules(rule_id) ON DELETE RESTRICT,
    active_multiplier NUMERIC(4,2) NOT NULL DEFAULT 1.00,
    active_sku_theme VARCHAR(48),
    last_spike_score NUMERIC(5,2) NOT NULL DEFAULT 0.00,
    live_capacity_utilization_pct NUMERIC(5,2) NOT NULL DEFAULT 0.00,
    live_rider_eta_min INT NOT NULL DEFAULT 15,
    is_store_unserviceable BOOLEAN NOT NULL DEFAULT FALSE,
    capacity_updated_at_utc TIMESTAMPTZ,
    approval_suppressed_rule_id UUID REFERENCES ad_rules(rule_id) ON DELETE SET NULL,
    approval_suppressed_until_utc TIMESTAMPTZ,
    state_seq INT NOT NULL DEFAULT 0,
    last_billed_hour_utc TIMESTAMPTZ,
    state_entered_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    cooldown_until_utc TIMESTAMPTZ,
    updated_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 4. Daily IST Spend Cap Guardrail
CREATE TABLE IF NOT EXISTS daily_spend_ledger (
    spend_date_ist DATE NOT NULL,
    pin_code VARCHAR(10) NOT NULL REFERENCES geo_holdout_assignments(pin_code),
    committed_spend_inr NUMERIC(12,2) NOT NULL DEFAULT 0.00,
    boost_activations INT NOT NULL DEFAULT 0,
    updated_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (spend_date_ist, pin_code)
);

-- 5. Full Webhook, Shadow & Suppression Audit Trail
CREATE TABLE IF NOT EXISTS webhook_audit_logs (
    log_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key UUID NOT NULL,
    pin_code VARCHAR(10) NOT NULL,
    city_id VARCHAR(8) NOT NULL,
    cohort VARCHAR(16) NOT NULL,
    rule_id UUID REFERENCES ad_rules(rule_id) ON DELETE SET NULL,
    platform VARCHAR(16) NOT NULL,
    sku_theme VARCHAR(48) NOT NULL DEFAULT 'GENERAL_SURGE',
    action VARCHAR(32) NOT NULL CHECK (action IN (
        'BOOST_START', 'BOOST_RESET', 'SUPPRESSED_CONTROL',
        'SUPPRESSED_BUDGET_CAP', 'SUPPRESSED_SUPPLY_CONSTRAINED',
        'SHADOW_SIMULATED', 'APPROVAL_PENDING'
    )),
    spike_score NUMERIC(5,2) NOT NULL,
    applied_multiplier NUMERIC(4,2) NOT NULL,
    request_payload JSONB NOT NULL,
    hmac_signature VARCHAR(128),
    http_status INT,
    response_body JSONB,
    attempt_count INT NOT NULL DEFAULT 0,
    delivery_status VARCHAR(24) NOT NULL CHECK (delivery_status IN ('PENDING', 'DELIVERED', 'FAILED', 'SUPPRESSED')),
    lease_until_utc TIMESTAMPTZ,
    latency_ms INT,
    created_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_webhook_outbound_idempotency
    ON webhook_audit_logs (idempotency_key)
    WHERE action IN ('BOOST_START', 'BOOST_RESET');

CREATE INDEX IF NOT EXISTS idx_webhook_audit_created
    ON webhook_audit_logs (created_at_utc DESC);

CREATE INDEX IF NOT EXISTS idx_webhook_outbox_pending
    ON webhook_audit_logs (delivery_status, created_at_utc, lease_until_utc)
    WHERE delivery_status = 'PENDING';

-- 6. Built-In Ad Sandbox Campaign State (Written by ad_sandbox/)
CREATE TABLE IF NOT EXISTS sandbox_ad_campaigns (
    campaign_key VARCHAR(64) PRIMARY KEY,
    platform VARCHAR(16) NOT NULL,
    pin_code VARCHAR(10) NOT NULL,
    external_adset_id VARCHAR(64) NOT NULL,
    sku_theme VARCHAR(48) NOT NULL DEFAULT 'GENERAL_SURGE',
    base_budget_paise BIGINT NOT NULL,
    current_budget_paise BIGINT NOT NULL,
    current_multiplier NUMERIC(4,2) NOT NULL DEFAULT 1.00,
    last_idempotency_key UUID,
    last_signature_verified BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 7. Ad Sandbox Full Idempotency Ledger
CREATE TABLE IF NOT EXISTS sandbox_processed_webhooks (
    idempotency_key UUID PRIMARY KEY,
    campaign_key VARCHAR(64) NOT NULL REFERENCES sandbox_ad_campaigns(campaign_key),
    action VARCHAR(24) NOT NULL,
    processed_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 8. Human-in-the-Loop Pending Approvals Queue
CREATE TABLE IF NOT EXISTS pending_boost_approvals (
    approval_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    pin_code VARCHAR(10) NOT NULL REFERENCES geo_holdout_assignments(pin_code),
    city_id VARCHAR(8) NOT NULL,
    rule_id UUID REFERENCES ad_rules(rule_id) ON DELETE SET NULL,
    platform VARCHAR(16) NOT NULL,
    sku_theme VARCHAR(48) NOT NULL DEFAULT 'GENERAL_SURGE',
    proposed_multiplier NUMERIC(4,2) NOT NULL,
    spike_score NUMERIC(5,2) NOT NULL,
    primary_driver VARCHAR(120) NOT NULL,
    projected_hourly_spend_inr NUMERIC(10,2) NOT NULL,
    status VARCHAR(16) NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'APPROVED', 'REJECTED', 'EXPIRED')),
    expires_at_utc TIMESTAMPTZ NOT NULL,
    decided_by VARCHAR(80),
    decided_at_utc TIMESTAMPTZ,
    created_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_pending_approvals_status
    ON pending_boost_approvals (status, expires_at_utc);

-- ==============================================================================
-- Seed 30 Indian Metro Pin Codes (Synchronized with shared/pincodes.json)
-- ==============================================================================
INSERT INTO geo_holdout_assignments (
    pin_code, city_id, zone_name, cohort,
    daily_base_budget_inr, daily_cap_inr,
    dark_store_capacity_hr, max_capacity_utilization_pct, max_rider_eta_min,
    spillover_pin_codes
) VALUES
    -- Bengaluru (BLR): 5 TREATMENT, 5 CONTROL
    ('560034', 'BLR', 'Koramangala',     'TREATMENT', 5000.00, 2500.00, 440, 85.00, 35, ARRAY['560102','560038']),
    ('560038', 'BLR', 'Indiranagar',     'TREATMENT', 5000.00, 2500.00, 420, 85.00, 35, ARRAY['560034','560001']),
    ('560066', 'BLR', 'Whitefield',      'TREATMENT', 5000.00, 2500.00, 400, 85.00, 35, ARRAY['560038','560102']),
    ('560102', 'BLR', 'HSR Layout',      'TREATMENT', 5000.00, 2500.00, 410, 85.00, 35, ARRAY['560034','560066']),
    ('560001', 'BLR', 'MG Road',         'TREATMENT', 5000.00, 2500.00, 360, 85.00, 35, ARRAY['560038','560034']),
    ('560037', 'BLR', 'Marathahalli',    'CONTROL',   5000.00, 2500.00, 430, 85.00, 35, ARRAY[]::TEXT[]),
    ('560078', 'BLR', 'JP Nagar',        'CONTROL',   5000.00, 2500.00, 390, 85.00, 35, ARRAY[]::TEXT[]),
    ('560043', 'BLR', 'Kalyan Nagar',    'CONTROL',   5000.00, 2500.00, 370, 85.00, 35, ARRAY[]::TEXT[]),
    ('560095', 'BLR', 'Koramangala 4th', 'CONTROL',   5000.00, 2500.00, 420, 85.00, 35, ARRAY[]::TEXT[]),
    ('560011', 'BLR', 'Jayanagar',       'CONTROL',   5000.00, 2500.00, 380, 85.00, 35, ARRAY[]::TEXT[]),
    -- Mumbai (BOM): 5 TREATMENT, 5 CONTROL
    ('400053', 'BOM', 'Andheri West',    'TREATMENT', 5000.00, 2500.00, 460, 85.00, 35, ARRAY['400050','400076']),
    ('400050', 'BOM', 'Bandra West',     'TREATMENT', 5000.00, 2500.00, 440, 85.00, 35, ARRAY['400053','400013']),
    ('400013', 'BOM', 'Lower Parel',     'TREATMENT', 5000.00, 2500.00, 410, 85.00, 35, ARRAY['400050','400001']),
    ('400076', 'BOM', 'Powai',           'TREATMENT', 5000.00, 2500.00, 395, 85.00, 35, ARRAY['400053','400050']),
    ('400001', 'BOM', 'Fort/Colaba',     'TREATMENT', 5000.00, 2500.00, 350, 85.00, 35, ARRAY['400013','400050']),
    ('400051', 'BOM', 'Bandra East',     'CONTROL',   5000.00, 2500.00, 430, 85.00, 35, ARRAY[]::TEXT[]),
    ('400058', 'BOM', 'Andheri East',    'CONTROL',   5000.00, 2500.00, 455, 85.00, 35, ARRAY[]::TEXT[]),
    ('400072', 'BOM', 'Chandivali',      'CONTROL',   5000.00, 2500.00, 390, 85.00, 35, ARRAY[]::TEXT[]),
    ('400025', 'BOM', 'Prabhadevi',      'CONTROL',   5000.00, 2500.00, 380, 85.00, 35, ARRAY[]::TEXT[]),
    ('400064', 'BOM', 'Malad West',      'CONTROL',   5000.00, 2500.00, 410, 85.00, 35, ARRAY[]::TEXT[]),
    -- Delhi NCR (DEL): 5 TREATMENT, 5 CONTROL
    ('110016', 'DEL', 'Hauz Khas',       'TREATMENT', 5000.00, 2500.00, 420, 85.00, 35, ARRAY['110017','110001']),
    ('110017', 'DEL', 'Malviya Nagar',   'TREATMENT', 5000.00, 2500.00, 390, 85.00, 35, ARRAY['110016','122002']),
    ('122002', 'DEL', 'DLF Cyber City',  'TREATMENT', 5000.00, 2500.00, 490, 85.00, 35, ARRAY['110016','110017']),
    ('201301', 'DEL', 'Noida Sec 18',    'TREATMENT', 5000.00, 2500.00, 400, 85.00, 35, ARRAY['110001','110016']),
    ('110001', 'DEL', 'Connaught Place', 'TREATMENT', 5000.00, 2500.00, 380, 85.00, 35, ARRAY['110016','201301']),
    ('110024', 'DEL', 'Lajpat Nagar',    'CONTROL',   5000.00, 2500.00, 410, 85.00, 35, ARRAY[]::TEXT[]),
    ('110048', 'DEL', 'Greater Kailash', 'CONTROL',   5000.00, 2500.00, 400, 85.00, 35, ARRAY[]::TEXT[]),
    ('122009', 'DEL', 'Gurugram Sec 29', 'CONTROL',   5000.00, 2500.00, 475, 85.00, 35, ARRAY[]::TEXT[]),
    ('201304', 'DEL', 'Noida Sec 62',    'CONTROL',   5000.00, 2500.00, 395, 85.00, 35, ARRAY[]::TEXT[]),
    ('110075', 'DEL', 'Dwarka',          'CONTROL',   5000.00, 2500.00, 375, 85.00, 35, ARRAY[]::TEXT[])
ON CONFLICT (pin_code) DO NOTHING;

-- Seed 30 initial IDLE rows into pin_code_state
INSERT INTO pin_code_state (pin_code, current_state)
SELECT pin_code, 'IDLE'
FROM geo_holdout_assignments
ON CONFLICT (pin_code) DO NOTHING;

-- Seed 60 default sandbox ad campaigns (META:{pin} and GOOGLE:{pin}, base 500,000 paise = INR 5,000)
INSERT INTO sandbox_ad_campaigns (
    campaign_key, platform, pin_code, external_adset_id, sku_theme,
    base_budget_paise, current_budget_paise, current_multiplier
)
SELECT
    'META:' || pin_code,
    'META',
    pin_code,
    'adset_' || pin_code || '_GENERAL_SURGE',
    'GENERAL_SURGE',
    (daily_base_budget_inr * 100)::BIGINT,
    (daily_base_budget_inr * 100)::BIGINT,
    1.00
FROM geo_holdout_assignments
ON CONFLICT (campaign_key) DO NOTHING;

INSERT INTO sandbox_ad_campaigns (
    campaign_key, platform, pin_code, external_adset_id, sku_theme,
    base_budget_paise, current_budget_paise, current_multiplier
)
SELECT
    'GOOGLE:' || pin_code,
    'GOOGLE',
    pin_code,
    'budget_' || pin_code || '_GENERAL_SURGE',
    'GENERAL_SURGE',
    (daily_base_budget_inr * 100)::BIGINT,
    (daily_base_budget_inr * 100)::BIGINT,
    1.00
FROM geo_holdout_assignments
ON CONFLICT (campaign_key) DO NOTHING;

-- Seed 4 sensible default driver-routed starter rules (idempotent deterministic UUIDs)
INSERT INTO ad_rules (
    rule_id, name, city_id, pin_code, platform, driver_filter, target_sku_theme,
    execution_mode, approval_ttl_minutes, trigger_threshold, reset_threshold,
    cooldown_minutes, max_multiplier, priority, is_enabled
) VALUES
    (
        '11111111-1111-4111-8111-111111111101',
        'Monsoon Rain Surge — Hot Beverages & Rainwear',
        'ALL', NULL, 'BOTH', 'RAIN', 'HOT_BEVERAGES_RAINWEAR',
        'AUTONOMOUS', 15, 75.00, 60.00, 120, 2.00, 30, TRUE
    ),
    (
        '11111111-1111-4111-8111-111111111102',
        'Summer Heatwave — Cold Drinks & Ice Cream',
        'ALL', NULL, 'BOTH', 'HEAT', 'COLD_DRINKS_SUMMER',
        'AUTONOMOUS', 15, 72.00, 58.00, 120, 1.85, 25, TRUE
    ),
    (
        '11111111-1111-4111-8111-111111111103',
        'Severe AQI Stay-Indoor — Air Care & Essentials',
        'DEL', NULL, 'META', 'AQI', 'AIR_CARE_INDOOR',
        'APPROVAL_REQUIRED', 15, 70.00, 55.00, 120, 1.75, 20, TRUE
    ),
    (
        '11111111-1111-4111-8111-111111111104',
        'General Metro Demand Surge Fallback',
        'ALL', NULL, 'BOTH', 'ANY', 'GENERAL_SURGE',
        'AUTONOMOUS', 15, 78.00, 62.00, 120, 1.90, 10, TRUE
    )
ON CONFLICT (rule_id) DO NOTHING;
