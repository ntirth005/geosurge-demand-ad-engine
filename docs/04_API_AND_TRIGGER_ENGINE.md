# Document 4: Backend APIs & Programmatic Ad-Trigger Engine

> **Repository:** `geosurge-demand-ad-engine` (**GeoSurge**)
> **Owned By:** Standalone Backend & Ad-Trigger Engineer (Teammate 1)
> **Build Stage:** Stage 3 (Steps 3.4–3.5)

---

## 4.1 FastAPI Service Architecture (`engine/`)

`engine/` runs on `engine:8000` (Python 3.12, FastAPI 0.115+, Uvicorn, SQLAlchemy 2.0 async + `asyncpg`, `clickhouse-connect`, `httpx`, plus `confluent-kafka` producer for `POST /api/v1/ingest/orders` in `DEPLOYMENT_MODE=full`).

```text
engine/
├── main.py                # Lifespan (DB pools, background rule poller), CORS, /docs
├── config.py              # Pydantic Settings (.env loading)
├── db/
│   ├── postgres.py        # Async SQLAlchemy engine & session factory (geosurge_oltp)
│   ├── clickhouse.py      # Read-only ClickHouse HTTP client (geosurge_olap)
│   ├── analytics_repo.py  # ANALYTICS_BACKEND switch (clickhouse | postgres Cloud-Lite mirror)
│   └── models.py          # ORM tables matching infra/postgres/01_init_oltp.sql
├── migrations/            # Alembic schema migrations for post-Day-1 production upgrades
├── routers/
│   ├── spikes.py          # GET /api/v1/spikes/live, /api/v1/geo/heatmap
│   ├── rules.py           # CRUD /api/v1/rules + POST /api/v1/rules/evaluate
│   ├── approvals.py       # GET /api/v1/approvals, POST /api/v1/approvals/{id}/decision
│   ├── ingest.py          # POST /api/v1/ingest/orders (Shopify/Petpooja/UrbanPiper), /ingest/store-capacity
│   ├── webhooks.py        # GET /api/v1/webhooks/logs, POST .../replay, GET .../sandbox-campaigns
│   ├── analytics.py       # GET /api/v1/analytics/incrementality
│   ├── system.py          # GET /api/v1/system/health, GET /metrics (Prometheus)
│   └── internal.py        # POST /internal/evaluate-now, GET /internal/active-boosts
└── services/
    ├── hysteresis.py      # Hysteresis + Supply Circuit Breaker + Driver/SKU Routing + Graduated Autonomy
    ├── adapters.py        # Pluggable AdPlatformAdapter (Meta v27.0 & Google Ads v26; SKU theme routing)
    └── dispatcher.py      # HMAC-SHA256 signing, UUIDv5 Idempotency-Key, 5x backoff & Outbox Sweeper
```

---

## 4.2 PostgreSQL 17 OLTP DDL (`infra/postgres/00_create_databases.sh` & `01_init_oltp.sql`)

* **Idempotent Multi-DB Bootstrap:** Because PostgreSQL does not support `CREATE DATABASE IF NOT EXISTS`, `infra/postgres/00_create_databases.sh` runs first in `/docker-entrypoint-initdb.d/` to create `airflow_meta` and `iceberg_meta` idempotently (via `pg_database` existence check + `\gexec`), before `01_init_oltp.sql` initializes `geosurge_oltp`.
* **Seed & Migrations:** `01_init_oltp.sql` seeds all 30 pin codes from `shared/pincodes.json` into `geo_holdout_assignments`, `pin_code_state` (`'IDLE'`), and `sandbox_ad_campaigns` (60 default rows: `META:{pin}` + `GOOGLE:{pin}` so FK constraints on `sandbox_processed_webhooks` never fail on first dispatch). For production upgrades after initial boot, schema changes MUST be applied via **Alembic** (`engine/migrations/`, executed cleanly by `alembic upgrade head` in startup/CI) rather than re-running `/docker-entrypoint-initdb.d/`.
* **Concurrency:** Uses row-level `SELECT ... FOR UPDATE` locks during rule evaluation to guarantee race-free state transitions, committing state before async HTTP dispatch.

```sql
-- 1. Stratified Geo-Holdout Master Assignment & Dark-Store Capacity (Seeded from shared/pincodes.json)
CREATE TABLE IF NOT EXISTS geo_holdout_assignments (
    pin_code VARCHAR(10) PRIMARY KEY,
    city_id VARCHAR(8) NOT NULL,
    zone_name VARCHAR(80) NOT NULL,
    cohort VARCHAR(16) NOT NULL CHECK (cohort IN ('TREATMENT', 'CONTROL')),
    daily_base_budget_inr NUMERIC(10,2) NOT NULL DEFAULT 5000.00,
    daily_cap_inr NUMERIC(10,2) NOT NULL DEFAULT 2500.00, -- Max incremental boost spend per pin/day (IST)
    dark_store_capacity_hr INT NOT NULL DEFAULT 380,
    max_capacity_utilization_pct NUMERIC(5,2) NOT NULL DEFAULT 85.00,
    max_rider_eta_min INT NOT NULL DEFAULT 35,
    spillover_pin_codes TEXT[] NOT NULL DEFAULT '{}',    -- Adjacent TREATMENT-only fallback pins
    updated_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. User-Configured Ad-Trigger Hysteresis Rules (Driver/SKU Routing + Graduated Autonomy)
CREATE TABLE IF NOT EXISTS ad_rules (
    rule_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(120) NOT NULL,
    city_id VARCHAR(8) NOT NULL,                -- 'BLR', 'BOM', 'DEL', or 'ALL'
    pin_code VARCHAR(10),                       -- NULL applies to all city pin codes
    platform VARCHAR(16) NOT NULL CHECK (platform IN ('META', 'GOOGLE', 'BOTH')),
    driver_filter VARCHAR(16) NOT NULL DEFAULT 'ANY' CHECK (driver_filter IN ('ANY', 'RAIN', 'HEAT', 'AQI', 'EVENT')),
    target_sku_theme VARCHAR(48) NOT NULL DEFAULT 'GENERAL_SURGE', -- e.g. HOT_BEVERAGES_RAINWEAR, COLD_DRINKS_SUMMER
    execution_mode VARCHAR(24) NOT NULL DEFAULT 'AUTONOMOUS' CHECK (execution_mode IN ('SHADOW', 'APPROVAL_REQUIRED', 'AUTONOMOUS')),
    approval_ttl_minutes INT NOT NULL DEFAULT 15 CHECK (approval_ttl_minutes BETWEEN 5 AND 60),
    trigger_threshold NUMERIC(5,2) NOT NULL CHECK (trigger_threshold BETWEEN 40 AND 99),
    reset_threshold NUMERIC(5,2) NOT NULL,      -- Must be < trigger_threshold (Hysteresis)
    cooldown_minutes INT NOT NULL DEFAULT 120 CHECK (cooldown_minutes >= 15),
    max_multiplier NUMERIC(4,2) NOT NULL DEFAULT 2.00 CHECK (max_multiplier BETWEEN 1.05 AND 2.50),
    priority INT NOT NULL DEFAULT 10,           -- Higher wins if multiple rules match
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
    capacity_updated_at_utc TIMESTAMPTZ,         -- OMS telemetry TTL anchor (expires after 45 min)
    approval_suppressed_rule_id UUID REFERENCES ad_rules(rule_id) ON DELETE SET NULL,
    approval_suppressed_until_utc TIMESTAMPTZ,   -- Prevents re-pinging after REJECT/EXPIRED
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
    lease_until_utc TIMESTAMPTZ,                 -- Outbox worker lease preventing concurrent mid-retry sweeps
    latency_ms INT,
    created_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Enforce strict idempotency uniqueness for outbound mutations without crashing repeated intra-hour suppressions
CREATE UNIQUE INDEX IF NOT EXISTS uq_webhook_outbound_idempotency
    ON webhook_audit_logs (idempotency_key)
    WHERE action IN ('BOOST_START', 'BOOST_RESET');

-- 6. Built-In Ad Sandbox Campaign State (Written by ad_sandbox/)
CREATE TABLE IF NOT EXISTS sandbox_ad_campaigns (
    campaign_key VARCHAR(64) PRIMARY KEY,       -- e.g. 'META:400053' or 'GOOGLE:400053'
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

-- 7. Ad Sandbox Full Idempotency Ledger (Prevents out-of-order delayed retries overwriting newer state)
CREATE TABLE IF NOT EXISTS sandbox_processed_webhooks (
    idempotency_key UUID PRIMARY KEY,
    campaign_key VARCHAR(64) NOT NULL REFERENCES sandbox_ad_campaigns(campaign_key),
    action VARCHAR(24) NOT NULL,
    processed_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 8. Human-in-the-Loop Pending Approvals Queue (execution_mode = 'APPROVAL_REQUIRED')
CREATE TABLE IF NOT EXISTS pending_boost_approvals (
    approval_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    pin_code VARCHAR(10) NOT NULL REFERENCES geo_holdout_assignments(pin_code),
    city_id VARCHAR(8) NOT NULL,
    rule_id UUID REFERENCES ad_rules(rule_id) ON DELETE SET NULL, -- Nullable for historical audit after rule deletion; DELETE blocked while status='PENDING'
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
```

---

## 4.3 Frozen REST API Contract (Integration Contract #2)

Auto-documented at `GET http://localhost:8000/docs` and `GET http://localhost:8000/openapi.json`.

| Method & Path | Purpose | Key Query / Body Params | Primary Response Shape |
| :--- | :--- | :--- | :--- |
| `GET /api/v1/spikes/live` | Ranked live pin-code surge feed (joins `gold_demand_scores FINAL`, `hot_orders_minute FINAL`, `pin_code_state`) | `city_id`, `min_score`, `limit=30` | `{items: [{pin_code, city_id, zone_name, cohort, spike_score, exogenous_lift_pct, recommended_multiplier, current_state, active_multiplier, active_sku_theme, primary_driver, primary_driver_category, scoring_mode, top_drivers: [...], hot_orders_15m, live_capacity_utilization_pct, live_rider_eta_min}]}` |
| `GET /api/v1/geo/heatmap` | Geospatial choropleth/bubble payload for all 30 pins | `city_id=ALL`, `horizon_offset_h=0` | `{generated_at_utc, pins: [{pin_code, lat, lon, zone_name, cohort, spike_score, precip_mm, us_aqi, primary_driver_category, scoring_mode, current_state, active_multiplier, live_capacity_utilization_pct, is_store_unserviceable}]}` |
| `GET /api/v1/rules` | List all ad-trigger rules | `city_id`, `enabled_only` | `{rules: [AdRuleOut]}` |
| `POST /api/v1/rules` | Create new hysteresis rule | `{name, city_id, pin_code?, platform, driver_filter?, target_sku_theme?, execution_mode?, approval_ttl_minutes?, trigger_threshold, reset_threshold, cooldown_minutes, max_multiplier, priority}` | `201 Created` (`AdRuleOut`); validates `reset_threshold <= trigger_threshold - 10` |
| `PATCH /api/v1/rules/{rule_id}` | Toggle enable/disable or update thresholds/mode (returns `409` if disabling a currently active rule) | Partial `AdRuleUpdate` | `200 OK` (`AdRuleOut`) or `409 Conflict` |
| `DELETE /api/v1/rules/{rule_id}` | Delete rule (blocked with `409` if currently `active_rule_id` OR if `PENDING` approvals exist; historical audit/approval rows preserve via `ON DELETE SET NULL`) | `rule_id` | `204 No Content` or `409 Conflict` |
| `POST /api/v1/rules/evaluate` | UI-safe trigger for immediate rule evaluation pass (Streamlit / Next.js View 2) | — | `{evaluated_pins, boosts_started, boosts_reset, approvals_queued, shadow_simulated, suppressed_control, suppressed_budget, suppressed_supply}` |
| `GET /api/v1/approvals` | List `PENDING` / recent human-in-the-loop boost proposals | `status=PENDING`, `city_id` | `{items: [PendingApprovalOut]}` |
| `POST /api/v1/approvals/{approval_id}/decision` | 1-click approve or reject a queued boost (locks `pending_boost_approvals` + `pin_code_state FOR UPDATE`, verifies `PENDING`, TTL & `IDLE`) | Header `X-API-Key` (UI/BFF) OR signed Slack/WhatsApp callback (`X-Slack-Signature` / HMAC action token); `{decision: "APPROVE"|"REJECT", decided_by}` | `200 OK` (`PendingApprovalOut`), `409 Conflict` if not `IDLE`, or `410 Gone` if expired |
| `POST /api/v1/ingest/orders` | Plug-and-play live POS order ingestion (`source=native|shopify|petpooja|urbanpiper`) → Kafka `orders.pos.stream` (`cloud_lite`: Postgres mirror) | Vendor HMAC (`X-Shopify-Hmac-Sha256` / Petpooja / UrbanPiper secret) or `X-API-Key` (`native`), vendor order JSON | `202 Accepted` `{ingested_count, order_ids}` |
| `POST /api/v1/ingest/store-capacity` | Dark-store capacity, rider ETA & unserviceable status feed (sets `capacity_updated_at_utc`; auto-expires after 45 min) | Header `X-API-Key`, `{pin_code, utilization_pct?, rider_eta_min?, is_unserviceable?}` | `200 OK` `{pin_code, capacity_updated_at_utc}` |
| `GET /api/v1/webhooks/logs` | Paginated audit trail + HMAC & status | `city_id`, `action`, `delivery_status`, `limit=50` | `{total, items: [WebhookAuditOut]}` |
| `POST /api/v1/webhooks/replay` | Re-dispatch a `FAILED` webhook audit entry using original `idempotency_key` | `{log_id}` | `200 OK` (`WebhookAuditOut`) |
| `GET /api/v1/webhooks/sandbox-campaigns` | Proxy `ad-sandbox:8001/sandbox/campaigns` for dashboard View 3 | — | `{campaigns: [SandboxCampaignOut]}` |
| `GET /api/v1/analytics/incrementality` | Geo-Holdout Treatment vs. Control iROAS + pin-level Welch's t-test (guards `n < 2` / zero-variance so `t_stat`/`p_value` return JSON `null`, never `NaN`) | `city_id=ALL`, `window_days=7` | `{treatment_gmv, control_gmv, incremental_gmv, incremental_ad_spend, iroas, lift_pct, t_stat, p_value, is_significant, by_city: [...]}` |
| `GET /api/v1/system/health` | Unified stack observability probe (`deployment_mode`-aware; marks unconfigured streaming probes `skipped` in `cloud_lite`) | — | `{overall_status, deployment_mode, services: {kafka, clickhouse, postgres, iceberg_rest, seaweedfs, ad_sandbox}, kafka_checkpoint_lag, latest_score_age_sec}` |
| `GET /metrics` | Prometheus text exposition metrics (boost activations, suppressions, webhook latency, score freshness, DLQ depth) | — | `text/plain; version=0.0.4` |
| `POST /internal/evaluate-now` | Internal service trigger for rule evaluation pass (Airflow / Demo script) | Header `X-Internal-Token` | `{evaluated_pins, boosts_started, boosts_reset, approvals_queued, shadow_simulated, suppressed_control, suppressed_budget, suppressed_supply}` |
| `GET /internal/active-boosts` | Active multipliers consumed by `pos_simulator.py` | Header `X-Internal-Token` | `{"400053": 1.85, "560034": 1.45}` |

---

## 4.4 Hysteresis State Machine, Supply Circuit Breaker & Rollout Modes (`engine/services/hysteresis.py`)

Evaluated per pin code inside a single Postgres transaction (`SELECT ... FROM pin_code_state WHERE pin_code = :p FOR UPDATE`):

1. **Rule Matching, Driver-to-SKU Routing & Priority:** When `current_state == 'BOOST_ACTIVE'`, ALWAYS evaluate reset threshold and target platform against `pin_code_state.active_rule_id` (so editing priorities or rules mid-boost never orphans a pin or sends `BOOST_RESET` to the wrong platform). Otherwise (`IDLE`), select enabled rules matching `pin_code` (exact match beats city-wide wildcard `pin_code IS NULL` beats `city_id = 'ALL'`) AND matching `driver_filter` (exact `driver_filter == primary_driver_category` beats `'ANY'`), tie-broken by highest `priority`, then newest `created_at_utc`. The winning rule supplies `target_sku_theme` (e.g. `HOT_BEVERAGES_RAINWEAR`, `COLD_DRINKS_SUMMER`, `AIR_CARE_INDOOR`) for creative/adset routing.
2. **Hard Control-Group Guardrail (Guardrail #8):**
   If `cohort == 'CONTROL'` and `spike_score >= rule.trigger_threshold`:
   * DO NOT transition state to `BOOST_ACTIVE`, DO NOT queue approvals, and DO NOT invoke webhook dispatcher.
   * Write `webhook_audit_logs` row with `action = 'SUPPRESSED_CONTROL'`, `delivery_status = 'SUPPRESSED'`, `applied_multiplier = 1.00`.
3. **Dark-Store Supply & Rider-ETA Circuit Breaker (with OMS Telemetry Expiry):**
   External OMS fields (`live_capacity_utilization_pct`, `live_rider_eta_min`, `is_store_unserviceable`) are valid ONLY while fresh (`capacity_updated_at_utc IS NOT NULL AND NOW() - capacity_updated_at_utc <= INTERVAL '45 minutes'`, configurable via `SUPPLY_TELEMETRY_TTL_MINUTES`). Once expired, `engine/` ignores stale OMS values and evaluates purely against derived velocity (`derived_utilization_pct = (hot_orders_15m * 4.0 / dark_store_capacity_hr) * 100`, default ETA `15 min`, `is_store_unserviceable = FALSE`) so a silent OMS feed can never permanently trip-lock a pin. A pin is **supply-constrained** if `(oms_fresh AND is_store_unserviceable)` OR `max(oms_util_if_fresh, derived_utilization_pct) >= max_capacity_utilization_pct` (default `85%`) OR `(oms_fresh AND live_rider_eta_min > max_rider_eta_min)` (default `35 min`):
   * If `IDLE` and surging: log `action = 'SUPPRESSED_SUPPLY_CONSTRAINED'`, `delivery_status = 'SUPPRESSED'`, keep `IDLE`, and include any spare-capacity (`< 70%`) adjacent `TREATMENT` pin from `spillover_pin_codes` in `response_body.recommended_spillover_pins` (never referencing `CONTROL` pins).
   * If already `BOOST_ACTIVE`: log `SUPPRESSED_SUPPLY_CONSTRAINED` and immediately transition `BOOST_ACTIVE` → `COOLDOWN` (`BOOST_RESET`) so paid ads stop driving unfulfillable orders.
4. **Daily IST Spend Cap Guardrail (Hourly Accrual × Platforms):**
   Convert `NOW()` to `Asia/Kolkata` date (`spend_date_ist`), truncated to `current_hour_utc` for idempotent hourly billing (`last_billed_hour_utc`). Compute incremental hourly cost across active platforms (`platform_count = 2` if `rule.platform == 'BOTH'` else `1`):
   $$\Delta \text{cost} = \frac{\text{daily\_base\_budget\_inr}}{24} \cdot (\text{target\_multiplier} - 1.0) \cdot \text{platform\_count}$$
   * When `IDLE` and `committed_spend_inr + delta_cost > daily_cap_inr`, log `action = 'SUPPRESSED_BUDGET_CAP'`, `delivery_status = 'SUPPRESSED'`, and keep state `IDLE`.
   * When already `BOOST_ACTIVE` and `current_hour_utc > last_billed_hour_utc`, accrue `delta_cost` if within cap (recording `hourly_ad_spend` in ClickHouse); if `committed_spend_inr + delta_cost > daily_cap_inr`, log `SUPPRESSED_BUDGET_CAP` and transition `BOOST_ACTIVE` → `COOLDOWN` (`BOOST_RESET`) so spending stops immediately.
5. **Graduated Autonomy Execution Modes (`SHADOW` / `APPROVAL_REQUIRED` / `AUTONOMOUS`):**
   First, if `approval_suppressed_until_utc` is set and `spike_score < rule.reset_threshold` (or `NOW() >= approval_suppressed_until_utc`), clear `approval_suppressed_until_utc = NULL` and `approval_suppressed_rule_id = NULL`. When an `IDLE` `TREATMENT` pin passes Supply and Budget guardrails with `spike_score >= rule.trigger_threshold`:
   * **`SHADOW`:** Keep `current_state = 'IDLE'`, do NOT accrue spend or call ad APIs, and write `webhook_audit_logs` with `action = 'SHADOW_SIMULATED'`, `delivery_status = 'SUPPRESSED'`, recording the exact payload and projected spend for risk-free pilot evaluation.
   * **`APPROVAL_REQUIRED`:** If `approval_suppressed_rule_id == rule.rule_id AND NOW() < approval_suppressed_until_utc` (from a recent `REJECT` or `EXPIRED`), skip silently without re-pinging `APPROVAL_WEBHOOK_URL`. Otherwise insert a row into `pending_boost_approvals` (`status = 'PENDING'`, `expires_at_utc = NOW() + approval_ttl_minutes`, deduplicating if an unexpired `PENDING` approval already exists for `(pin_code, rule_id)`), log `action = 'APPROVAL_PENDING'`, and notify `APPROVAL_WEBHOOK_URL` (Slack/WhatsApp 1-click card).
     * **`POST /api/v1/approvals/{approval_id}/decision` Locking & State Rules:** Executes inside a single Postgres transaction locking `pending_boost_approvals FOR UPDATE` and `pin_code_state FOR UPDATE`. Validates `approval.status == 'PENDING'`, `NOW() < expires_at_utc` (else `410 Gone`), and `pin_code_state.current_state == 'IDLE'` (else `409 Conflict`).
     * On **`REJECT`** (or on sweeper **`EXPIRED`**): set `pin_code_state.approval_suppressed_rule_id = approval.rule_id` and `approval_suppressed_until_utc = NOW() + rule.cooldown_minutes` so the same surge does not re-queue on the next evaluation cycle.
     * On **`APPROVE`**: re-verify Supply and Budget Cap guardrails, then transition `IDLE` → `BOOST_ACTIVE`, set `lease_until_utc = NOW() + INTERVAL '60 seconds'` on the `PENDING` audit row, commit lock release, and dispatch `BOOST_START`.
   * **`AUTONOMOUS`:** Transition directly `IDLE` → `BOOST_ACTIVE`: increment `state_seq`, set `active_multiplier = min(recommended_multiplier, rule.max_multiplier)` and `active_sku_theme = rule.target_sku_theme`, record `last_billed_hour_utc` and initial `delta_cost` in `daily_spend_ledger`, persist audit intent (`delivery_status = 'PENDING'`, `lease_until_utc = NOW() + INTERVAL '60 seconds'`), commit transaction to release the Postgres row lock, then dispatch `BOOST_START` webhook asynchronously (also syncing spend into ClickHouse `geosurge_olap.hourly_ad_spend`).
6. **Locked Mid-Boost State, Reset & Cooldown (Preserve `sku_theme` for `BOOST_RESET`):**
   * **While `BOOST_ACTIVE` (No Mid-Boost Churn):** `active_multiplier` and `active_sku_theme` remain **locked** until `COOLDOWN` (no mid-boost `BOOST_UPDATE` webhooks); only hourly spend accrual, Supply Circuit Breaker checks, and `reset_threshold` / cap checks occur.
   * **`BOOST_ACTIVE` → `COOLDOWN`:** Triggered when `spike_score < active_rule.reset_threshold` (at least 10 points below trigger threshold to eliminate bid flapping), when the daily IST spend cap is exceeded, OR when the Supply Circuit Breaker fires. **Capture `reset_sku_theme = pin_code_state.active_sku_theme or 'GENERAL_SURGE'` BEFORE mutating state**, build and persist the `BOOST_RESET` `request_payload` (targeting `adset_{pin_code}_{reset_sku_theme}` / `budget_{pin_code}_{reset_sku_theme}`) with `delivery_status = 'PENDING'` and `lease_until_utc = NOW() + INTERVAL '60 seconds'`, increment `state_seq`, reset `active_multiplier = 1.00`, clear `active_sku_theme = NULL`, set `cooldown_until_utc = NOW() + active_rule.cooldown_minutes`, commit row lock release, then dispatch the persisted `BOOST_RESET` payload asynchronously.
   * **`COOLDOWN` → `IDLE`:** Triggered when `NOW() >= cooldown_until_utc`. No webhook needed; pin code becomes eligible for future surges.
7. **Transactional Outbox Crash-Recovery & Approval Expiry Sweeper (`dispatcher.py`):**
   A background asyncio task in `engine/main.py` runs every 30 seconds to:
   * (a) Mark overdue `pending_boost_approvals` rows as `EXPIRED` and set `pin_code_state.approval_suppressed_until_utc = NOW() + rule.cooldown_minutes` (preventing immediate re-queue spam while the storm persists).
   * (b) Select `webhook_audit_logs` rows with `delivery_status = 'PENDING'` where `created_at_utc < NOW() - INTERVAL '60 seconds'` AND `(lease_until_utc IS NULL OR lease_until_utc < NOW())` using `FOR UPDATE SKIP LOCKED`, renew `lease_until_utc = NOW() + INTERVAL '60 seconds'`, commit, and dispatch them using their persisted `idempotency_key` and `request_payload`. The 60-second cutoff/lease safely exceeds the worst-case 5-attempt retry window (`0.5 + 1 + 2 + 4 + 8 = 15.5s` plus HTTP timeouts), eliminating duplicate concurrent dispatches mid-retry.

---

## 4.5 Production-Shaped Ad Adapters, HMAC Signing & Sandbox (`ad_sandbox/`)

### Outbound Payload Adapters (`engine/services/adapters.py`)
* **Meta Marketing API v27.0 (`POST http://ad-sandbox:8001/v27.0/act_900100/adsets/adset_{pin_code}_{sku_theme}`):**
  ```json
  {
    "daily_budget": 925000,
    "status": "ACTIVE",
    "targeting": {
      "geo_locations": {"zips": [{"key": "IN:400053"}]}
    },
    "geosurge_metadata": {
      "pin_code": "400053",
      "action": "BOOST_START",
      "sku_theme": "HOT_BEVERAGES_RAINWEAR",
      "multiplier": 1.85,
      "spike_score": 84.6,
      "primary_driver": "Heavy Rainfall (18.6 mm/hr)"
    }
  }
  ```
  *(Budget represented in minor currency units — INR paise — matching real Meta API specifications; `sku_theme` routes spend to the driver-matched creative ad set.)*
* **Google Ads API v26 (`POST http://ad-sandbox:8001/v26/customers/900200/campaignBudgets:mutate`):**
  ```json
  {
    "operations": [
      {
        "update": {
          "resourceName": "customers/900200/campaignBudgets/budget_400053_HOT_BEVERAGES_RAINWEAR",
          "amountMicros": "9250000000"
        },
        "updateMask": "amount_micros"
      }
    ],
    "geosurge_metadata": {
      "pin_code": "400053",
      "action": "BOOST_START",
      "sku_theme": "HOT_BEVERAGES_RAINWEAR",
      "multiplier": 1.85,
      "spike_score": 84.6
    }
  }
  ```

### Security, Idempotency & Retry Policy (`engine/services/dispatcher.py`)
* **HMAC-SHA256 Header:** `X-GeoSurge-Signature: sha256=<hmac.new(WEBHOOK_SECRET, canonical_json_bytes, hashlib.sha256).hexdigest()>` — `dispatcher.py` sends raw `content=canonical_json_bytes` (`Content-Type: application/json`), and `ad_sandbox` verifies directly over `await request.body()` (never re-serialized JSON).
* **Idempotency Header:** `Idempotency-Key: <uuid5(NAMESPACE_DNS, f"{rule_id}:{pin_code}:{hour_bucket_utc}:{action}:{platform}:{state_seq}")>`
* **Retry Backoff:** Up to **5 attempts** on HTTP `5xx` or network timeout with exponential backoff (`0.5s`, `1s`, `2s`, `4s`, `8s` + jitter) executed outside the PostgreSQL `FOR UPDATE` transaction lock. Updates final `attempt_count`, `http_status`, `latency_ms`, and `delivery_status` in `webhook_audit_logs`.

### Built-In Ad Sandbox Receiver (`ad_sandbox/main.py`, Port `8001`)
* Verifies `X-GeoSurge-Signature` using `hmac.compare_digest` over raw request bytes (rejects tampered requests with `401 Unauthorized`).
* **Canonical `campaign_key` Mapping:** Explicitly parses `{pin_code}` from `geosurge_metadata.pin_code` (cross-checked against `adset_(\d+)_(.+)` for Meta or `budget_(\d+)_(.+)` for Google) and maps every SKU-themed request back to the canonical seeded key `META:{pin_code}` or `GOOGLE:{pin_code}`, updating `external_adset_id` and `sku_theme` on that row so `sandbox_processed_webhooks.campaign_key` FK always matches.
* Inside a single Postgres transaction, execute strictly in this dedup-first order so replayed or out-of-order webhooks NEVER overwrite `current_budget_paise`:
  1. `INSERT INTO sandbox_ad_campaigns (...) VALUES (...) ON CONFLICT (campaign_key) DO NOTHING` (ensures the canonical parent row exists to satisfy the FK without mutating live budget state).
  2. `INSERT INTO sandbox_processed_webhooks (idempotency_key, campaign_key, action) VALUES (...) ON CONFLICT (idempotency_key) DO NOTHING RETURNING idempotency_key` — if no row is returned, return `200 OK` with `{"deduplicated": true}` immediately.
  3. Only when step 2 inserts a new key, execute `UPDATE sandbox_ad_campaigns SET ... WHERE campaign_key = :k AND updated_at_utc <= :event_ts_utc` (monotonic timestamp guard preventing delayed out-of-order retries from overwriting a newer `BOOST_RESET`).
* Exposes `GET /sandbox/campaigns` and `GET /sandbox/health` for live UI inspection and E2E assertions. When `CLOUD_LITE_EMBED_SANDBOX=true`, `engine/main.py` mounts the `ad_sandbox` FastAPI router directly under `/sandbox` and dispatches in-process/loopback so both share a single free PaaS container.

---

## 4.6 Production Security, Cloud-Lite Mode & Live Ad-Account Readiness

1. **Mutating Route Protection, Vendor Webhooks & Approval Callback Security:**
   * All UI/operator mutating `/api/v1/*` endpoints (`POST/PATCH/DELETE /api/v1/rules*`, `POST /api/v1/webhooks/replay`, `POST /api/v1/approvals/{approval_id}/decision`, `POST /api/v1/ingest/store-capacity`, and `POST /api/v1/ingest/orders?source=native`) require header `X-API-Key` matching `API_WRITE_KEY` (verified with `hmac.compare_digest`). Streamlit `dashboard/api_client.py` (and Next.js Server Actions/Route Handlers in Doc 7) injects this key strictly server-side so browsers never see it.
   * **External POS Vendor Webhooks (`POST /api/v1/ingest/orders?source=shopify|petpooja|urbanpiper`):** Verify vendor-native payload signatures over raw request bytes instead of requiring a custom `X-API-Key` header — specifically `X-Shopify-Hmac-Sha256` (base64 HMAC-SHA256 using `SHOPIFY_WEBHOOK_SECRET`), and `X-Petpooja-Signature` / `X-UrbanPiper-Signature` (using `PETPOOJA_WEBHOOK_SECRET` / `URBANPIPER_WEBHOOK_SECRET`), allowing `X-API-Key` fallback only in `APP_ENV=development`.
   * **Slack / WhatsApp 1-Click Approval Callbacks:** When `POST /api/v1/approvals/{approval_id}/decision` is invoked from an external Slack interactive button or WhatsApp webhook instead of the dashboard, authenticate via signed callback verification (`X-Slack-Signature` + `X-Slack-Request-Timestamp` within 5 min using `SLACK_SIGNING_SECRET`, or an HMAC-SHA256 signed action token scoped to `approval_id + expires_at_utc` using `WEBHOOK_SECRET`) rather than embedding a static `X-API-Key`.
   * Optional `READONLY_DEMO_MODE=true` returns `403 Forbidden` with a clear message on destructive edits (`DELETE /api/v1/rules/{id}`) while permitting read views and rate-limited evaluations on public portfolio demos.
   * Apply per-IP rate limiting (e.g., `10 req/min` on `POST /api/v1/rules/evaluate` and `POST /api/v1/webhooks/replay`) via `slowapi` or Caddy to prevent abuse on public URLs.
2. **Fail-Fast Production Secret Validation:**
   * When `APP_ENV=production`, `engine/config.py` and `ad_sandbox/main.py` MUST raise a startup `ValueError` if `WEBHOOK_SECRET`, `INTERNAL_SERVICE_TOKEN`, `API_WRITE_KEY`, or `POSTGRES_PASSWORD` are unset, shorter than 24 characters, or match sample dev values from `.env.example`.
3. **Cloud-Lite Analytical Backend Contract (Decision #4 Resolved):**
   * `engine/db/analytics_repo.py` defines a thin `AnalyticsRepository` interface with two implementations controlled by `ANALYTICS_BACKEND`:
     * `clickhouse` (default, `DEPLOYMENT_MODE=full`): Queries ClickHouse `geosurge_olap.* FINAL`.
     * `postgres` (`DEPLOYMENT_MODE=cloud_lite`): Queries mirrored analytical tables (`olap_gold_demand_scores`, `olap_hot_orders_minute`, `olap_hourly_actuals`, `olap_hourly_ad_spend` provisioned by optional `infra/postgres/02_cloud_lite_olap.sql`) populated every 3 hours by GitHub Actions `scripts/cloud_lite_seed.py` (which loads the pinned `.joblib` model artifact externally so Render's 512 MB web service never imports LightGBM/SHAP).
   * In `DEPLOYMENT_MODE=cloud_lite`, `GET /api/v1/system/health` probes `postgres` + `ad_sandbox` (embedded) and reports `kafka`, `iceberg_rest`, `seaweedfs`, and `clickhouse` (if `ANALYTICS_BACKEND=postgres`) as `{"status": "skipped", "reason": "cloud_lite_mode"}` so `overall_status` accurately reflects `healthy`.
4. **Live Ad-Platform Adapter Switch (`WEBHOOK_TARGET_MODE`):**
   * `engine/services/adapters.py` isolates transport behind `AdPlatformAdapter`:
     * `sandbox` (default): Posts HMAC-signed payloads to `AD_SANDBOX_URL` (`http://ad-sandbox:8001` or embedded `/sandbox`).
     * `live`: Routes Meta v27.0 calls to `https://graph.facebook.com/v27.0/...` (Bearer `META_SYSTEM_USER_TOKEN`) and Google Ads v26 calls to `https://googleads.googleapis.com/v26/...` (OAuth2 + `GOOGLE_ADS_DEVELOPER_TOKEN`), while preserving the exact same hysteresis state machine, daily IST caps, Control-group isolation, and Postgres audit logs.

