# Document 4: Backend APIs & Programmatic Ad-Trigger Engine

> **Repository:** `geosurge-demand-ad-engine` (**GeoSurge**)
> **Owned By:** Standalone Backend & Ad-Trigger Engineer (Teammate 1)
> **Build Stage:** Stage 3 (Steps 3.4–3.5)

---

## 4.1 FastAPI Service Architecture (`engine/`)

`engine/` runs on `engine:8000` (Python 3.12, FastAPI 0.115+, Uvicorn, SQLAlchemy 2.0 async + `asyncpg`, `clickhouse-connect`, `httpx`).

```text
engine/
├── main.py                # Lifespan (DB pools, background rule poller), CORS, /docs
├── config.py              # Pydantic Settings (.env loading)
├── db/
│   ├── postgres.py        # Async SQLAlchemy engine & session factory (geosurge_oltp)
│   ├── clickhouse.py      # Read-only ClickHouse HTTP client (geosurge_olap)
│   └── models.py          # ORM tables matching infra/postgres/01_init_oltp.sql
├── routers/
│   ├── spikes.py          # GET /api/v1/spikes/live, /api/v1/geo/heatmap
│   ├── rules.py           # CRUD /api/v1/rules
│   ├── webhooks.py        # GET /api/v1/webhooks/logs, POST /api/v1/webhooks/replay
│   ├── analytics.py       # GET /api/v1/analytics/incrementality
│   ├── system.py          # GET /api/v1/system/health
│   └── internal.py        # POST /internal/evaluate-now, GET /internal/active-boosts
└── services/
    ├── hysteresis.py      # Deterministic IDLE / BOOST_ACTIVE / COOLDOWN state machine
    ├── adapters.py        # Meta Marketing API v27.0 & Google Ads v18 payload builders
    └── dispatcher.py      # HMAC-SHA256 signing, UUIDv5 Idempotency-Key & 5x backoff
```

---

## 4.2 PostgreSQL 17 OLTP DDL (`infra/postgres/01_init_oltp.sql`)

Database: `geosurge_oltp`. Uses row-level `SELECT ... FOR UPDATE` locks during rule evaluation to guarantee race-free state transitions.

```sql
-- 1. Stratified Geo-Holdout Master Assignment (Seeded from shared/pincodes.json)
CREATE TABLE IF NOT EXISTS geo_holdout_assignments (
    pin_code VARCHAR(10) PRIMARY KEY,
    city_id VARCHAR(8) NOT NULL,
    zone_name VARCHAR(80) NOT NULL,
    cohort VARCHAR(16) NOT NULL CHECK (cohort IN ('TREATMENT', 'CONTROL')),
    daily_base_budget_inr NUMERIC(10,2) NOT NULL DEFAULT 5000.00,
    daily_cap_inr NUMERIC(10,2) NOT NULL DEFAULT 15000.00,
    updated_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. User-Configured Ad-Trigger Hysteresis Rules
CREATE TABLE IF NOT EXISTS ad_rules (
    rule_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(120) NOT NULL,
    city_id VARCHAR(8) NOT NULL,                -- 'BLR', 'BOM', 'DEL', or 'ALL'
    pin_code VARCHAR(10),                       -- NULL applies to all city pin codes
    platform VARCHAR(16) NOT NULL CHECK (platform IN ('META', 'GOOGLE', 'BOTH')),
    trigger_threshold NUMERIC(5,2) NOT NULL CHECK (trigger_threshold BETWEEN 40 AND 99),
    reset_threshold NUMERIC(5,2) NOT NULL,      -- Must be < trigger_threshold (Hysteresis)
    cooldown_minutes INT NOT NULL DEFAULT 120 CHECK (cooldown_minutes >= 15),
    max_multiplier NUMERIC(4,2) NOT NULL DEFAULT 2.00 CHECK (max_multiplier BETWEEN 1.05 AND 2.50),
    priority INT NOT NULL DEFAULT 10,           -- Higher wins if multiple rules match
    is_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_hysteresis_gap CHECK (reset_threshold <= trigger_threshold - 10)
);

-- 3. Live Hysteresis State Machine per Pin Code
CREATE TABLE IF NOT EXISTS pin_code_state (
    pin_code VARCHAR(10) PRIMARY KEY REFERENCES geo_holdout_assignments(pin_code),
    current_state VARCHAR(20) NOT NULL CHECK (current_state IN ('IDLE', 'BOOST_ACTIVE', 'COOLDOWN')),
    active_rule_id UUID REFERENCES ad_rules(rule_id),
    active_multiplier NUMERIC(4,2) NOT NULL DEFAULT 1.00,
    last_spike_score NUMERIC(5,2) NOT NULL DEFAULT 0.00,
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

-- 5. Full Webhook & Suppression Audit Trail
CREATE TABLE IF NOT EXISTS webhook_audit_logs (
    log_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key UUID NOT NULL UNIQUE,
    pin_code VARCHAR(10) NOT NULL,
    city_id VARCHAR(8) NOT NULL,
    cohort VARCHAR(16) NOT NULL,
    rule_id UUID REFERENCES ad_rules(rule_id),
    platform VARCHAR(16) NOT NULL,
    action VARCHAR(24) NOT NULL CHECK (action IN ('BOOST_START', 'BOOST_RESET', 'SUPPRESSED_CONTROL', 'SUPPRESSED_BUDGET_CAP')),
    spike_score NUMERIC(5,2) NOT NULL,
    applied_multiplier NUMERIC(4,2) NOT NULL,
    request_payload JSONB NOT NULL,
    hmac_signature VARCHAR(128),
    http_status INT,
    response_body JSONB,
    attempt_count INT NOT NULL DEFAULT 0,
    delivery_status VARCHAR(24) NOT NULL CHECK (delivery_status IN ('DELIVERED', 'FAILED', 'SUPPRESSED')),
    latency_ms INT,
    created_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 6. Built-In Ad Sandbox Campaign State (Written by ad_sandbox/)
CREATE TABLE IF NOT EXISTS sandbox_ad_campaigns (
    campaign_key VARCHAR(64) PRIMARY KEY,       -- e.g. 'META:400053' or 'GOOGLE:400053'
    platform VARCHAR(16) NOT NULL,
    pin_code VARCHAR(10) NOT NULL,
    external_adset_id VARCHAR(64) NOT NULL,
    base_budget_paise BIGINT NOT NULL,
    current_budget_paise BIGINT NOT NULL,
    current_multiplier NUMERIC(4,2) NOT NULL DEFAULT 1.00,
    last_idempotency_key UUID,
    last_signature_verified BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

---

## 4.3 Frozen REST API Contract (Integration Contract #2)

Auto-documented at `GET http://localhost:8000/docs` and `GET http://localhost:8000/openapi.json`.

| Method & Path | Purpose | Key Query / Body Params | Primary Response Shape |
| :--- | :--- | :--- | :--- |
| `GET /api/v1/spikes/live` | Ranked live pin-code surge feed | `city_id`, `min_score`, `limit=30` | `{items: [{pin_code, city_id, zone_name, cohort, spike_score, exogenous_lift_pct, recommended_multiplier, current_state, active_multiplier, primary_driver, top_drivers: [...], hot_orders_15m}]}` |
| `GET /api/v1/geo/heatmap` | Geospatial choropleth/bubble payload for all 30 pins | `city_id=ALL`, `horizon_offset_h=0` | `{generated_at_utc, pins: [{pin_code, lat, lon, zone_name, cohort, spike_score, precip_mm, us_aqi, current_state, active_multiplier}]}` |
| `GET /api/v1/rules` | List all ad-trigger rules | `city_id`, `enabled_only` | `{rules: [AdRuleOut]}` |
| `POST /api/v1/rules` | Create new hysteresis rule | `{name, city_id, pin_code?, platform, trigger_threshold, reset_threshold, cooldown_minutes, max_multiplier, priority}` | `201 Created` (`AdRuleOut`); validates `reset_threshold <= trigger_threshold - 10` |
| `PATCH /api/v1/rules/{rule_id}` | Toggle enable/disable or update thresholds | Partial `AdRuleUpdate` | `200 OK` (`AdRuleOut`) |
| `DELETE /api/v1/rules/{rule_id}` | Delete rule (blocked if currently active) | `rule_id` | `204 No Content` or `409 Conflict` |
| `GET /api/v1/webhooks/logs` | Paginated audit trail + HMAC & status | `city_id`, `action`, `delivery_status`, `limit=50` | `{total, items: [WebhookAuditOut]}` |
| `GET /api/v1/analytics/incrementality` | Geo-Holdout Treatment vs. Control iROAS + Welch's t-test | `city_id=ALL`, `window_days=7` | `{treatment_gmv, control_gmv, incremental_gmv, incremental_ad_spend, iroas, lift_pct, t_stat, p_value, is_significant, by_city: [...]}` |
| `GET /api/v1/system/health` | Unified stack observability probe | — | `{overall_status, services: {kafka, clickhouse, postgres, iceberg_rest, seaweedfs, ad_sandbox}, kafka_consumer_lag, latest_score_age_sec}` |
| `POST /internal/evaluate-now` | Trigger immediate rule evaluation pass (Airflow / Demo script) | Header `X-Internal-Token` | `{evaluated_pins, boosts_started, boosts_reset, suppressed_control, suppressed_budget}` |
| `GET /internal/active-boosts` | Active multipliers consumed by `pos_simulator.py` | Header `X-Internal-Token` | `{"400053": 1.85, "560034": 1.45}` |

---

## 4.4 Hysteresis State Machine & Conflict Resolution (`engine/services/hysteresis.py`)

Evaluated per pin code inside a single Postgres transaction (`SELECT ... FROM pin_code_state WHERE pin_code = :p FOR UPDATE`):

1. **Rule Matching & Priority:** Select enabled rules matching `pin_code` (exact match beats city-wide wildcard `pin_code IS NULL` beats `city_id = 'ALL'`), tie-broken by highest `priority`, then newest `created_at_utc`.
2. **Hard Control-Group Guardrail (Guardrail #8):**
   If `cohort == 'CONTROL'` and `spike_score >= rule.trigger_threshold`:
   * DO NOT transition state to `BOOST_ACTIVE`.
   * DO NOT invoke webhook dispatcher.
   * Write `webhook_audit_logs` row with `action = 'SUPPRESSED_CONTROL'`, `delivery_status = 'SUPPRESSED'`, `applied_multiplier = 1.00`.
3. **Daily IST Spend Cap Guardrail:**
   Convert `NOW()` to `Asia/Kolkata` date (`spend_date_ist`). Compute incremental hourly budget cost:
   $$\Delta \text{cost} = \frac{\text{daily\_base\_budget\_inr}}{24} \cdot (\text{target\_multiplier} - 1.0)$$
   If `committed_spend_inr + delta_cost > daily_cap_inr`, log `action = 'SUPPRESSED_BUDGET_CAP'`, `delivery_status = 'SUPPRESSED'`, and keep state unchanged.
4. **Deterministic State Transitions:**
   * **`IDLE` → `BOOST_ACTIVE`:** Triggered when `spike_score >= rule.trigger_threshold`. Set `active_multiplier = min(recommended_multiplier, rule.max_multiplier)`. Dispatch `BOOST_START` webhook.
   * **`BOOST_ACTIVE` → `COOLDOWN`:** Triggered ONLY when `spike_score < rule.reset_threshold` (at least 10 points below trigger threshold to eliminate bid flapping). Reset `active_multiplier = 1.00`, set `cooldown_until_utc = NOW() + rule.cooldown_minutes`. Dispatch `BOOST_RESET` webhook.
   * **`COOLDOWN` → `IDLE`:** Triggered when `NOW() >= cooldown_until_utc`. No webhook needed; pin code becomes eligible for future surges.

---

## 4.5 Production-Shaped Ad Adapters, HMAC Signing & Sandbox (`ad_sandbox/`)

### Outbound Payload Adapters (`engine/services/adapters.py`)
* **Meta Marketing API v27.0 (`POST http://ad-sandbox:8001/v27.0/act_900100/adsets/adset_{pin_code}`):**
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
      "multiplier": 1.85,
      "spike_score": 84.6,
      "primary_driver": "Heavy Rainfall (18.6 mm/hr)"
    }
  }
  ```
  *(Budget represented in minor currency units — INR paise — matching real Meta API specifications.)*
* **Google Ads API v18 (`POST http://ad-sandbox:8001/v18/customers/900200/campaignBudgets:mutate`):**
  ```json
  {
    "operations": [
      {
        "update": {
          "resourceName": "customers/900200/campaignBudgets/budget_400053",
          "amountMicros": "9250000000"
        },
        "updateMask": "amount_micros"
      }
    ],
    "geosurge_metadata": {
      "pin_code": "400053",
      "action": "BOOST_START",
      "multiplier": 1.85,
      "spike_score": 84.6
    }
  }
  ```

### Security, Idempotency & Retry Policy (`engine/services/dispatcher.py`)
* **HMAC-SHA256 Header:** `X-GeoSurge-Signature: sha256=<hmac.new(WEBHOOK_SECRET, canonical_json_bytes, hashlib.sha256).hexdigest()>`
* **Idempotency Header:** `Idempotency-Key: <uuid5(NAMESPACE_DNS, f"{rule_id}:{pin_code}:{hour_bucket_utc}:{action}:{platform}")>`
* **Retry Backoff:** Up to **5 attempts** on HTTP `5xx` or network timeout with exponential backoff (`0.5s`, `1s`, `2s`, `4s`, `8s` + jitter). Records final `attempt_count`, `http_status`, `latency_ms`, and `delivery_status` in `webhook_audit_logs`.

### Built-In Ad Sandbox Receiver (`ad_sandbox/main.py`, Port `8001`)
* Verifies `X-GeoSurge-Signature` using `hmac.compare_digest` (rejects tampered requests with `401 Unauthorized`).
* Deduplicates via `last_idempotency_key` (returns `200 OK` with `{"deduplicated": true}` on replay without double-mutating budget).
* Persists active budget state into `sandbox_ad_campaigns` and exposes `GET /sandbox/campaigns` and `GET /sandbox/health` for live UI inspection and E2E assertions.
