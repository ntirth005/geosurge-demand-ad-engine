# GeoSurge Doc 08 — Multi-Source Big Data Integration, SKU Subgroups & Factor Switch Design

> **Scope:** Extends GeoSurge's existing weather/AQI + POS core (`docs/01`–`06`) with **4 production big-data factor streams**, **hierarchical SKU subgroups**, and a **runtime factor ON/OFF switch**—while strictly obeying all 10 Hard Architectural Guardrails in `AGENT.md`.

---

## 1. The 4 Factor Groups & How We Acquire the Data

| Factor Group | Concrete Data Sources | Acquisition Method | Target Kafka Topic / API | Cadence & Volume Profile |
| :--- | :--- | :--- | :--- | :--- |
| **1. Dark-Store WMS Inventory** | Stock depth (`on_hand_qty`), `is_out_of_stock`, `near_expiry_qty`, `replenishment_eta_min` per `(pin_code, sku_id)` | **Push Webhook + Poll Fallback:** WMS/OMS pushes deltas to `POST /api/v1/ingest/wms-inventory` (HMAC-verified), or `ingestion/wms_poller.py` polls every 2 min | `wms.inventory.delta` | High-frequency delta stream (`~30 pins × 200–500 SKUs`) |
| **2. Structured External APIs** | **Weather/AQI:** Open-Meteo Forecast + Air Quality (existing)<br>**Official Match/Events:** Cricket/IPL/concert schedule + live match-state API<br>**Road Traffic:** TomTom / Google Traffic congestion index & `travel_time_ratio` per pin centroid | **Batched Poll (`ingestion/`):**<br>• `weather_poller.py` (existing, 15m)<br>• `events_feeder.py` upgraded with live match-state API (5m during live matches)<br>• `traffic_poller.py` (batched 30-pin route/flow check every 5m) | `weather.raw.hourly`<br>`events.local.feed`<br>`traffic.flow.hourly` | Low-quota batched HTTP calls; zero per-pin sequential loops |
| **3. First-Party POS & Market-Basket** | SKU-level order lines (`sku_id`, `qty`, `unit_price_inr`, `gross_margin_pct`) + historical co-occurrence pairs (`trigger_sku -> addon_sku`, lift, confidence) | **Streaming + Batch:**<br>• `pos_simulator.py` / `POST /api/v1/ingest/orders` emits line-item arrays<br>• Weekly Spark job computes `gold.sku_basket_affinity` | `orders.pos.stream` (extended `line_items[]`) | High-volume streaming orders; weekly Iceberg batch affinity |
| **4. Live App Search & Clickstream** | `app_open`, `search_query`, `search_no_results`, `view_sku`, `add_to_cart`, `checkout_abandon` per `(pin_code, user_session_hash, sku_subgroup)` | **Streaming Event Bus:** Mobile/web SDK events routed via `POST /api/v1/ingest/clickstream` or Kafka gateway | `clickstream.app.events` | Highest-velocity stream (15–30 min leading indicator before POS orders) |

---

## 2. Big Data Integration Architecture (No Watermark Deadlocks)

Per **Guardrail #3**, GeoSurge **never** performs streaming stream-to-stream joins in Spark. Every new factor follows the proven 3-job Medallion + Hot ClickHouse split:

```text
  [WMS / External APIs / POS / Clickstream]
                     │
                     ▼
          Apache Kafka 4.4.0 (UTC)
    ┌────────────────┴────────────────┐
    ▼                                 ▼
[Hot Path: <10s]                [Lakehouse Path: Hourly + Weekly]
stream_hot_signals_to_ch.py     stream_kafka_to_bronze.py (Iceberg Bronze)
    │                                 │
    ▼                                 ▼
ClickHouse OLAP                 Spark batch_medallion_silver_gold.py
• hot_orders_minute             • silver.spatiotemporal_hourly (+ traffic, clickstream, wms)
• hot_clickstream_5m (NEW)      • gold.hourly_demand_features (extended feature matrix)
• hot_wms_inventory (NEW)       • gold.sku_basket_affinity (NEW weekly Spark FP-Growth/lift)
    │                                 │
    └──────────────┬──────────────────┘
                   ▼
      forecasting/score.py + engine/
   (Applies Factor Switches + Subgroup Routing)
```

### Key Storage Additions (All Timestamps UTC per Guardrail #2)
1. **Iceberg Bronze (`lakehouse/`):**
   - `bronze.traffic_raw` (`pin_code`, `observed_at_utc`, `congestion_ratio`, `avg_speed_kmh`, `incident_severity`)
   - `bronze.wms_inventory_raw` (`pin_code`, `sku_id`, `sku_subgroup`, `on_hand_qty`, `near_expiry_qty`, `gross_margin_pct`, `updated_at_utc`)
   - `bronze.clickstream_raw` (`event_id`, `pin_code`, `event_type`, `search_term`, `sku_subgroup`, `event_ts_utc`)
2. **ClickHouse Hot Tables (`infra/clickhouse/`):**
   - `hot_clickstream_5m` (`ReplacingMergeTree(updated_at_utc)`): 5-minute tumbling counts of `app_opens`, `search_hits`, `cart_adds`, `cart_abandons` per `(pin_code, sku_subgroup)`.
   - `hot_wms_inventory` (`ReplacingMergeTree(updated_at_utc)`): latest stock health, `in_stock_sku_ratio`, `near_expiry_units`, and `avg_margin_pct` per `(pin_code, sku_subgroup)`.
3. **PostgreSQL OLTP (`engine/db/models.py`):**
   - `factor_switches` (runtime ON/OFF & weight control)
   - `sku_subgroup_catalog` (hierarchical SKU taxonomy)

---

## 3. Hierarchical SKU Taxonomy (Subgroups Inside an SKU Theme)

Instead of routing an entire broad `target_sku_theme` (e.g., `HOT_BEVERAGES_RAINWEAR`), every SKU belongs to a **3-level hierarchy**:

```text
Level 1: sku_theme (Macro Campaign Theme)
  └── Level 2: sku_subgroup (Actionable Ad-Set & Inventory Unit)
        └── Level 3: sku_tags (Margin / Expiry / Basket-Affinity Attributes)
```

### Example Mapping
| `sku_theme` (Level 1) | `sku_subgroup` (Level 2) | Example SKUs | `sku_tags` (Level 3) |
| :--- | :--- | :--- | :--- |
| `HOT_BEVERAGES_RAINWEAR` | `CHAI_COFFEE_INSTANT` | Masala Chai, Filter Coffee, Ginger Tea | `high_margin`, `basket_trigger` |
| `HOT_BEVERAGES_RAINWEAR` | `UMBRELLAS_PONCHOS` | Compact Umbrella, Rain Poncho | `high_margin`, `weather_rain` |
| `HOT_BEVERAGES_RAINWEAR` | `HOT_SNACKS_FRYUMS` | Samosa Pack, Pakora Mix, Instant Noodles | `impulse`, `cross_sell_chai` |
| `HYDRATION_COOLERS` | `ELECTROLYTES_ORS` | ORS Tetra, Glucose Powder, Coconut Water | `high_margin`, `weather_heat` |
| `HYDRATION_COOLERS` | `ICE_CREAM_SHAKES` | Tubs, Cold Coffee, Iced Tea | `perishable`, `impulse` |
| `ALL_WEATHER_CLEARANCE` | `NEAR_EXPIRY_BAKERY` | Fresh Bread, Croissants, Cut Fruit | `near_expiry`, `wastage_clear` |

### How Subgroup Selection Works Under the Hood
For any surging `(pin_code, hour)`:
1. **Inventory Gate (WMS):** Any `sku_subgroup` with `in_stock_sku_ratio < 0.30` in that pin's dark store is **excluded** (never advertise out-of-stock subgroups).
2. **Subgroup Opportunity Score:**
   $$\text{SubgroupScore}(p, g) = w_{\text{weather}} \cdot \text{DriverMatch}(g) + w_{\text{search}} \cdot \text{ClickstreamLift}(p, g) + w_{\text{basket}} \cdot \text{MarginBasketLift}(p, g) + w_{\text{wms}} \cdot \text{NearExpiryBoost}(p, g)$$
3. **Rule & Ad Payload Routing:** `AdRule` can target either a whole `sku_theme` (picking the top-scoring in-stock `sku_subgroup` dynamically) or pin a specific `sku_subgroup` (e.g., `CHAI_COFFEE_INSTANT`). Both `sku_theme` and `sku_subgroup` are sent in the HMAC-signed Meta/Google webhook payload.

---

## 4. Runtime Factor Switch (Turn Off Any Factor Affecting Final Score)

To let operators disable noisy or unwanted signals **without restarting containers or retraining models**, we introduce a Postgres-backed **Factor Switch Matrix**.

### 4.1 `factor_switches` Schema (PostgreSQL)
| Column | Type | Description |
| :--- | :--- | :--- |
| `factor_key` | `VARCHAR(40)` PK | `weather_precip`, `weather_heat`, `air_quality`, `local_events`, `road_traffic`, `wms_inventory`, `pos_basket_affinity`, `clickstream_search` |
| `display_name` | `VARCHAR(80)` | Human-readable label for Streamlit UI |
| `is_enabled` | `BOOLEAN` | `true` = contributes to score; `false` = completely masked/zeroed |
| `weight_multiplier` | `NUMERIC(4,2)` | Default `1.00` (`0.00`–`2.00` fine-tuning) |
| `scope_city_id` | `VARCHAR(8)` | `ALL` or `BLR`/`BOM`/`DEL` |
| `updated_at_utc` | `TIMESTAMPTZ` | Audit timestamp |

### 4.2 How Turning Off a Factor Affects the Final Score
When `is_enabled = false` for a `factor_key`:
1. **Counterfactual Feature Masking (`forecasting/score.py`):** During scoring, the corresponding feature group in $X_{\text{live}}$ is replaced with its neutral baseline value from $X_{\text{neutral}}$ (e.g., disabling `road_traffic` sets `congestion_ratio = 1.0`; disabling `weather_precip` sets `precip_mm = 0.0`). Because `exogenous_lift_pct` is computed from $\hat{y}(X_{\text{live}}) - \hat{y}(X_{\text{neutral}})$, masking a factor **mathematically zeroes out its impact on `spike_score`** and its SHAP bar.
2. **Subgroup & Guardrail Masking (`engine/services/hysteresis.py`):** Disabling `clickstream_search` or `pos_basket_affinity` sets its term to `0` in `SubgroupScore(p, g)` and skips that signal in rule evaluation.
3. **Live Auditability:** Every scored row records `disabled_factors_json` so View 0 & View 1 in Streamlit explicitly show *"Traffic factor is currently switched OFF by operator"*.

### 4.3 REST API & Streamlit Controls
- `GET /api/v1/factors/switches` — List all factor switches and current weights.
- `PATCH /api/v1/factors/switches/{factor_key}` — Toggle `is_enabled` or `weight_multiplier` (protected by `X-API-Key`).
- **Streamlit UI (View 2 & View 0):** Toggle switches for each factor + `"Re-Evaluate Scores"` button so you can flip a factor OFF and immediately watch the pin's Spike Score, SHAP chart, and chosen `sku_subgroup` update live.

---

## 5. Phased Implementation Plan (Next Micro-Steps)

1. **Step 5.1 — Contracts & Migrations:** Add `sku_subgroup_catalog`, `factor_switches`, and new Kafka/ClickHouse schemas in `shared/schemas.py`, Alembic migration `0002`, and `infra/clickhouse/`.
2. **Step 5.2 — Producers & Lakehouse Streams:** Add `traffic_poller.py`, `clickstream_simulator.py`, and extend `wms` / `pos_simulator.py` + Spark Bronze/Silver/Gold + ClickHouse hot tables.
3. **Step 5.3 — Scoring, Subgroup Router & Factor Switch Engine:** Update `forecasting/score.py` feature masking, `engine/routers/factors.py`, and `hysteresis.py` subgroup selection.
4. **Step 5.4 — Streamlit Factor Switchboard & Subgroup Inspector:** Add live ON/OFF factor toggles and `sku_subgroup` breakdown to Views 0, 1, and 2.
