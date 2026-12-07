# GeoSurge Doc 08 — Multi-Factor Product Assortment, 13×39 SKU Subgroup Taxonomy & Signal Fusion Architecture

> **Implementation Status:** **Implemented & Verified** across `shared/`, `ingestion/` (11 isolated Docker connectors), `infra/kafka/` (13 topics), `lakehouse/` (dual PySpark drivers with `subscribePattern="signals\\..*"`), `engine/`, `src/` (React/Vite Command Center `:3000`), `dashboard/` (Streamlit `:8501`), and `tests/`, strictly obeying all 10 Hard Architectural Guardrails in `AGENT.md`.
>
> All `signals.*` topics now land automatically into Iceberg `bronze.signal_events_raw` and ClickHouse `live_pillar_signals` via regex auto-discovery. Optional PostgreSQL runtime switchboards remain clearly separated in **Section 6**.

---

## 1. Web-Verified External API vs. Synthetic Data Availability (7 Signal Factors)

Before wiring each marketing factor into GeoSurge, live public API availability was audited against proprietary dark-store data boundaries. Every connector attempts live upstream API calls when optional keys are configured in `.env`, and falls back deterministically to curated/synthetic generators when keys are blank or upstream endpoints are unreachable.

| # | Signal Factor | Live Online Availability | Primary Providers & Endpoints | Free Tier / Constraints | GeoSurge Fallback / Synthetic Strategy | Kafka Topic | Implemented Module(s) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **1** | **Weather & Air Quality** | Live, free, no API key | Open-Meteo Forecast & Air Quality (`/v1/forecast`, `/v1/air-quality`) | 10,000 req/day non-commercial; 1 batched call covers all 30 pins (Guardrail #4) | Neutral/cached weather profile | `weather.raw.hourly` *(frozen core)* | `ingestion/weather_poller.py` |
| **2** | **Official Sports Match Schedules (IPL / Cricket / Football)** | Live APIs available (free key) | **CricketData.org / CricAPI** (`/v1/currentMatches`, `/v1/series_info`)<br>**TheSportsDB** (`/api/v1/json/{key}/eventsday.php`)<br>**Football-Data.org** (`/v4/matches`) | CricketData ~100 req/day; TheSportsDB 30 req/min (`key=3`); Football-Data 10 req/min | Curated Indian IPL / T20 / ISL metro fixtures mapped to BLR/BOM/DEL venues | `signals.sports.schedule` + mirrors high-impact city matches to `events.local.feed` | `ingestion/sports_schedule_poller.py`<br>`shared/product_assortment.py` |
| **3** | **Real-Time Road Traffic & Congestion** | Live APIs available (free key) | **TomTom Traffic Flow Segment Data API v4** (`flowSegmentData/absolute/10/json`)<br>**HERE Traffic Flow API v7** (`data.traffic.hereapi.com/v7/flow`)<br>*(Google Maps Routes API requires billing profile)* | TomTom ~20k–50k/mo free no CC; HERE freemium no CC | Deterministic IST rush-hour + rainfall congestion & rider-delay model | `signals.road.traffic` | `ingestion/traffic_poller.py`<br>`shared/product_assortment.py` |
| **4** | **Dark-Store WMS Inventory Feeds** | **Not publicly available** (proprietary dark-store stock) | Live ERP/WMS webhook push via `POST /api/v1/ingest/wms-inventory` (`X-API-Key`) or local file (`WMS_FEED_FILE`) | No public live corporate WMS feeds exist | Deterministic 39-subgroup dark-store SKU ledger (`available_qty`, `days_of_cover`, `hours_to_expiry`, OOS & near-expiry flags) | `signals.wms.inventory` | `ingestion/wms_inventory_feeder.py`<br>`engine/routers/ingest.py`<br>`shared/product_assortment.py` |
| **5** | **First-Party POS & Market Basket History** | **Proprietary** (offline public benchmarks only: UCI Groceries / Kaggle Instacart) | Live merchant POS webhooks (`Shopify`, `Petpooja`, `UrbanPiper`, `Native`) via `POST /api/v1/ingest/orders` | Real merchant baskets are private | Context-conditioned 1st-party synthetic POS baskets (rain / match / heat / AQI / festival / morning / baseline) + Apriori 2-itemset lift/support/confidence miner | `orders.pos.stream` *(frozen core)* | `shared/pos_adapters.py`<br>`shared/product_assortment.py` |
| **6** | **Live App Searches & Clickstream Logs** | **Proprietary** (1st-party mobile/web SDK; offline benchmarks: RetailRocket / Kaggle eCommerce) | Live app telemetry push via `POST /api/v1/ingest/clickstream` (`X-API-Key`) | Requires 1st-party app SDK instrumentation | Rolling 15-minute search velocity lift, add-to-cart (ATC) conversion rate & zero-result unmet-demand query simulator | `signals.app.clickstream` | `ingestion/clickstream_simulator.py`<br>`engine/routers/ingest.py`<br>`shared/product_assortment.py` |
| **7** | **Nearby Local Events, Holidays & Venues/POIs** | Live APIs available | **Nager.Date** (`/api/v3/PublicHolidays/{year}/IN`, free no key)<br>**OSM Overpass API** (`overpass-api.de/api/interpreter`, free no key, opt-in via `ENABLE_OSM_OVERPASS_LIVE=true`)<br>**Ticketmaster Discovery v2** (`5,000 req/day` free key)<br>**PredictHQ** (trial key) | Nager.Date & Overpass require no keys; Ticketmaster free key | Curated BLR/BOM/DEL stadiums, malls, tech parks, concert hubs & Indian festival calendar | `signals.nearby.pois` *(plus core `events.local.feed`)* | `ingestion/nearby_events_poller.py`<br>`shared/product_assortment.py` |

---

## 2. Implemented End-to-End Architecture (11 Isolated Connectors + 7-Pillar Fusion)

All **11 ingestion connectors** run as independent fault-isolated Docker containers (`geosurge-connector-*`, `192m` cap, `/tmp/connector.healthy` `HEALTHCHECK`) publishing into **13 Kafka topics** (`4` frozen core topics + `9` canonical `signals.*` topics carrying `SignalEnvelope` v1.0):

```text
  Keyless Live Web Feeds (LIVE_WEB)             API/Calendar & 1st-Party Webhooks
  • Open-Meteo (past_days=7 + forecast_days=2)  • CricketData / TheSportsDB / TomTom / HERE
  • Google News RSS (BLR / BOM / DEL alerts)    • Nager.Date / Ticketmaster / OSM Overpass
  • Google Trends India RSS (search spikes)     • POST /api/v1/ingest/{orders,wms,clickstream}
                       │                                       │
                       ▼                                       ▼
    11 Isolated Docker Connectors (x-connector-base)     engine/services/assortment_service.py
    • weather, events, pos, sports, traffic, wms,        • ClickHouse `live_pillar_signals FINAL`
      clickstream, nearby-pois, civic-news,              • Live TTL Override Cache (WMS/Clickstream)
      search-trends, market-pulse                        • Live Web Collector Cache (`seven_pillar_runtime.py`)
                       │                                       │
                       ▼                                       ▼
          Apache Kafka 4.4.0 (13 Topics)          shared/signal_envelope.py + product_assortment.py
          Core:    weather.raw.hourly             • 7 Pillars + [Auto-Discovered] Plugin Pillars
                   events.local.feed              • Exponential Half-Life Decay (0.5^(age/half_life))
                   orders.pos.stream              • 13 Categories x 39 Subcategories + Apriori Lift
                   dlq.ingestion.errors           • Dark-Store Calibrated WMS Stock Cover & OOS Veto
          Signals: signals.* (9 topics)                        │
                       │                                       ▼
          ┌────────────┴────────────┐             FastAPI (`engine/routers/assortment.py`) + Bridge (:3099)
          ▼                         ▼             • GET  /api/v1/assortment/seven-pillar/{pin_code}
    spark-bronze (:4040)      spark-hot-olap      • GET  /api/v1/assortment/connectors
    signals.* -> Iceberg      signals.* -> CH     • POST /api/v1/assortment/refresh-live-signals
    bronze.signal_events_raw  live_pillar_signals • POST /api/v1/assortment/simulate-signal
                                                  • GET  /api/v1/assortment/{recommendations,signals,data-sources,catalog}
                                                               │
                                         ┌─────────────────────┴──────────────────────┐
                                         ▼                                            ▼
                          React/Vite Command Center (:3000)            Streamlit View 5 (:8501)
                          • 7-Pillar Contribution Waterfall            • 7-Factor Feed Matrix
                          • Conclusion Diff Strip & Stock Veto         • 13x39 Subgroup Drilldown
                          • 6-Preset Real-Time Signal Injector         • Basket Bundles & WMS Ledger
                          • High-Density Stream Inspector Table        • 1-Click CSV / JSON Exports
                          • 11-Container Docker Fleet Health Tab
```

### Provenance Tagging & 7-Pillar Decay Scoring (`shared/signal_envelope.py` & `shared/seven_pillar_runtime.py`)
- **Explicit Provenance Tags:** Every signal is tagged `LIVE_WEB` (Open-Meteo, Google News RSS, Google Trends RSS), `CALENDAR_GEO` (Indian holidays/fixtures/POIs), `LIVE_DOCKER_ML` (LightGBM/SHAP), `LIVE_DOCKER_OPS` (ClickHouse/merchant webhooks), or `CAUSAL_SYNTHETIC` (dark-store stock/competitor ETA simulation when private feeds are unconfigured).
- **Exponential Half-Life Decay:** Each `SignalEnvelope` v1.0 carries `half_life_minutes` so recent shocks dominate while older events decay smoothly: $\Delta_{\text{eff}} = \Delta \cdot 0.5^{\text{age\_min} / \text{half\_life\_min}}$.
- **Auto-Discovered Plugin Pillars:** Any unknown `signal_pillar` arriving on a `signals.*` topic (e.g., `flight_delays` from Connector #12) is scored and displayed dynamically alongside the 7 core pillars with zero schema migrations.
- **Dark-Store Supply Circuit Breaker:** Sections with `< 15%` calibrated stock cover (`OUT_OF_STOCK` or critically low dark-store units) are automatically vetoed, pivoting the winning ad recommendation to the highest-scoring in-stock backup section.

### Shared Contract Layer (`shared/schemas.py` & `shared/pos_adapters.py`)
- **`SkuCategory` (`StrEnum`):** Expanded from 6 to all **13 categories** without breaking any existing frozen event contracts (`WeatherReading`, `LocalEvent`, `PosOrderEvent`, `DemandPrediction`, `TriggerDecisionEvent`).
- **`SkuSubgroup` (`StrEnum`):** Added all **39 canonical subcategory identifiers** matching `shared/product_assortment.py`.
- **New Pydantic v2 Contracts (`shared/schemas.py`):** `SportsMatchEvent`, `RoadTrafficEvent`, `WmsInventoryItemIngest`, `WmsInventoryIngestRequest`, `ClickstreamQueryItem`, `ClickstreamIngestRequest`.
- **POS Keyword Classification (`shared/pos_adapters.py`):** Expanded `_SKU_KEYWORDS` across all 13 categories with strict collision-safe precedence (e.g., `"filter coffee"` → `HOT_FOOD_BEVERAGE` before `"hepa"`/`"air purifier"` → `AIR_CARE_HEALTH`; `"liquid vaporizer"` → `PHARMA_OTC_WELLNESS` vs `"electric vaporizer"` → `AIR_CARE_HEALTH`; `"hair wax"` → `PERSONAL_CARE_GROOMING` without matching `"air"`).

---

## 3. Complete Hierarchical SKU Taxonomy (13 Categories × 39 Subcategories)

Every product range follows a strict **3-level hierarchy** stored canonically in `shared/product_assortment.py` (`PRODUCT_CATALOG`, `SkuDefinition`) and mirrored in `shared/schemas.py`:

```text
Level 1: sku_theme / sku_category (13 Macro Product Ranges)
  └── Level 2: sku_subgroup (39 Actionable Ad-Set & Dark-Store Inventory Units)
        └── Level 3: variations + commercial attributes (Flavor / Size / Type, MRP, Margin %, Perishable, Heat-Sensitive, Ad Hook)
```

### 3.1 Original 6 Core Categories (18 Subcategories)

| Category (`sku_theme`) | Subcategory (`sku_subgroup`) | SKU ID | Example Product Variations (Flavor / Size / Type) | MRP (INR) | Margin % | Attributes |
| :--- | :--- | :--- | :--- | :---: | :---: | :--- |
| **`HOT_FOOD_BEVERAGE`** | `CHAI_COFFEE_PREMIX` | `SKU-HFB-01` | Masala Chai (10-sachet), Ginger Cardamom (250g), Filter Coffee (250g) | 185 | 34% | Rain / evening driver |
| | `HOT_SNACKS_READY_MEALS` | `SKU-HFB-02` | Onion Pakora Mix, Punjabi Samosa (4pc/8pc), Steamed Momos | 155 | 38% | Perishable, rain cross-sell |
| | `SOUPS_NOODLES_BOWLS` | `SKU-HFB-03` | Cup Noodles (Masala/Schezwan), Tomato Soup, Khichdi Cup | 140 | 32% | Traffic / late-night comfort |
| **`RAINWEAR_UMBRELLA`** | `UMBRELLAS_WINDPROOF` | `SKU-RNW-01` | 2-Fold Compact, 3-Fold Auto-Open, Oversized Golf | 499 | 44% | High-margin rain surge |
| | `RAINCOATS_PONCHOS` | `SKU-RNW-02` | Commuter Poncho, Two-Piece Rider Suit (M/L/XL) | 449 | 48% | High-margin rain surge |
| | `WATERPROOF_FOOTWEAR_GEAR` | `SKU-RNW-03` | Silicone Shoe Covers, Waterproof Phone Pouch, Bag Cover | 249 | 46% | Monsoon commuter basket add-on |
| **`COLD_DRINKS_ICE_CREAM`** | `ICE_CREAM_TUBS_BARS` | `SKU-CDI-01` | Belgian Chocolate 750ml, Mango Tub, Chocobar 4-Pack | 320 | 36% | Perishable, **heat-sensitive** (gridlock melt guard) |
| | `HYDRATION_ELECTROLYTES` | `SKU-CDI-02` | Tender Coconut (200ml × 4), Lemon ORS, Glucose D | 220 | 35% | Perishable, heatwave driver |
| | `SODAS_MIXERS_ENERGY` | `SKU-CDI-03` | Cola 6-Pack, Ginger Ale, Tonic Water, Energy Drink | 290 | 30% | Sports watch-party & heat |
| **`AIR_CARE_HEALTH`** | `RESPIRATORY_MASKS` | `SKU-ACH-01` | N95 Adult (5-Pack), Kids N95, KN95 Black | 399 | 45% | High AQI (`US AQI > 140`) |
| | `PURIFIERS_FILTERS` | `SKU-ACH-02` | HEPA H13 Filter, Carbon Pre-Filter, Car Air Purifier | 1499 | 40% | High ticket, AQI spike |
| | `STEAM_THROAT_RELIEF` | `SKU-ACH-03` | Electric Vaporizer, Tulsi Lozenges, Nasal Inhaler | 295 | 43% | Smog / seasonal throat care |
| **`SNACKS_PARTY`** | `CHIPS_NACHOS_DIPS` | `SKU-SNP-01` | Loaded Nachos + Salsa, Kettle Chips (Peri-Peri/Sea Salt) | 260 | 41% | Primary IPL/sports trigger |
| | `ICE_PARTY_MIXERS` | `SKU-SNP-02` | Party Ice 2kg, Cocktail Mixers, Soda 1.25L | 215 | 47% | Perishable, heat-sensitive, high-margin match bundle |
| | `DESSERTS_BITE_SWEETS` | `SKU-SNP-03` | Brownie Bites, Choco Lava Cup, Party Popcorn | 235 | 42% | Perishable, impulse cross-sell |
| **`GROCERY_ESSENTIALS`** | `DAIRY_BREAD_EGGS` | `SKU-GRC-01` | Full Cream Milk (500ml/1L), Brown Bread, 6/12 Eggs | 215 | 22% | Perishable, morning & traffic staples |
| | `COOKING_MEAL_KITS` | `SKU-GRC-02` | Paneer Gravy Kit, Pasta Sauce + Penne, Dal Tadka Kit | 295 | 31% | Perishable, evening commute gridlock |
| | `FRESH_FRUITS_VEGGIES` | `SKU-GRC-03` | Seasonal Fruit Basket, Cut Salad Box, Tomato/Onion 1kg | 265 | 28% | Perishable, near-expiry clearance candidate |

### 3.2 Seven New High-Margin Expansion Categories (21 Subcategories)

| Category (`sku_theme`) | Subcategory (`sku_subgroup`) | SKU ID | Example Product Variations (Flavor / Size / Type) | MRP (INR) | Margin % | Primary Demand Drivers |
| :--- | :--- | :--- | :--- | :---: | :---: | :--- |
| **`PERSONAL_CARE_GROOMING`** | `SUN_HEAT_PROTECTION` | `SKU-PCG-01` | SPF 50 Gel (50g/100g), Aloe Vera Gel, Lip Balm SPF | 425 | 52% | Heat / UV spikes |
| | `DEO_WIPES_HYGIENE` | `SKU-PCG-02` | Wet Wipes (25/50ct), Pocket Deodorant, Face Wash | 245 | 50% | Humid commute & evening concerts |
| | `SHAVING_QUICK_GROOM` | `SKU-PCG-03` | Travel Razor Kit, Dry Shampoo, Hair Wax | 360 | 54% | Nearby nightlife, festivals & events |
| **`PHARMA_OTC_WELLNESS`** | `MOSQUITO_VECTOR_CARE` | `SKU-POT-01` | Liquid Vaporizer Refill, Roll-On Repellent, Electric Racquet | 310 | 48% | Monsoon rain / humidity spikes |
| | `PAIN_FEVER_FIRST_AID` | `SKU-POT-02` | Antiseptic Liquid, Bandage Pack, Pain Relief Spray | 285 | 46% | Always-on urgent local intent |
| | `GUT_DIGESTIVE_RELIEF` | `SKU-POT-03` | Antacid Sachets, Probiotic Drink, ORS Powder | 195 | 49% | Post-party / heat / sports nights |
| **`ELECTRONICS_ACCESSORIES`** | `CHARGING_POWER_BACKUP` | `SKU-ELC-01` | 10,000mAh Power Bank, USB-C Fast Cable, 20W Adapter | 1199 | 42% | Storm outages & tech-park rush |
| | `BATTERIES_LIGHTING` | `SKU-ELC-02` | AA/AAA 4-Pack, Rechargeable Emergency LED Bulb | 380 | 45% | Heavy monsoon power-cut backup |
| | `AUDIO_MOBILE_ESSENTIALS` | `SKU-ELC-03` | Wired Type-C Earphones, Car Phone Mount | 549 | 47% | Heavy road traffic & office hubs |
| **`CLEANING_HOUSEHOLD`** | `DISINFECTANTS_FLOOR_CARE` | `SKU-CLN-01` | Pine/Citrus Disinfectant (500ml/1L), Bathroom Cleaner | 270 | 44% | Monsoon hygiene & holidays |
| | `LAUNDRY_FABRIC_CARE` | `SKU-CLN-02` | Liquid Detergent Pods, Fabric Conditioner, Stain Remover | 395 | 43% | Damp weather indoor drying |
| | `TRASH_PEST_UTILITY` | `SKU-CLN-03` | Biodegradable Garbage Bags (M/L), Drain Cleaner | 225 | 46% | Post-party cleanup & monsoon drains |
| **`BABY_PET_CARE`** | `DIAPERS_WIPES_BABY` | `SKU-BPC-01` | Diaper Pants (S/M/L/XL), Unscented Baby Wipes 72ct | 540 | 38% | Traffic-jam & rainy-day replenishment |
| | `BABY_FOOD_FORMULA` | `SKU-BPC-02` | Infant Cereal, Fruit Puree Pouch, Stage-1/2 Formula | 480 | 36% | Perishable, urgent parent convenience |
| | `PET_FOOD_TREATS` | `SKU-BPC-03` | Adult Dog Gravy Pouch, Cat Dry Food 400g, Chew Sticks | 365 | 44% | Rainy-evening residential convenience |
| **`SEASONAL_FESTIVAL_GIFTING`** | `POOJA_RITUAL_KITS` | `SKU-SFG-01` | Agarbatti + Camphor, Ghee Diya Pack, Pooja Thali | 299 | 52% | Public holidays & Indian festivals |
| | `SWEETS_CHOCOLATE_BOXES` | `SKU-SFG-02` | Assorted Mithai 250g, Truffle Gift Box, Dry Fruit Pack | 599 | 49% | Perishable, heat-sensitive, gifting surges |
| | `GREETING_WRAP_PARTY` | `SKU-SFG-03` | Gift Bag + Ribbon, Birthday Candles, Balloons | 199 | 58% | Highest margin; holiday & party surges |
| **`BREAKFAST_DAIRY_RTE`** | `CEREALS_OATS_GRANOLA` | `SKU-BDR-01` | Rolled Oats 500g, Protein Muesli, Choco Granola | 345 | 41% | Morning IST window (`06:00–11:00`) |
| | `SPREADS_JAMS_HONEY` | `SKU-BDR-02` | Creamy/Crunchy Peanut Butter, Raw Honey, Berry Jam | 310 | 43% | Morning & WFH convenience |
| | `COLD_BREW_PROTEIN_SHAKES` | `SKU-BDR-03` | Iced Latte Can, 25g Protein Shake (Choc/Vanilla) | 240 | 45% | Perishable, heat-sensitive, morning + heat |

---

## 4. Implemented 7-Factor Scoring, WMS Gating & Subgroup Ranking Logic

Implemented in `shared/product_assortment.py` (`score_product_ranges_for_pin`) and orchestrated per pin/city by `engine/services/assortment_service.py`:

1. **7 Additive Factor Contributions per Category (`0`–`100` clamped):**
   - **`weather_aqi` (`0..32`):** Maps live precipitation (`mm`), apparent temperature (`°C`), US AQI, and `Asia/Kolkata` morning window (`06:00–11:00 IST`) to each category (e.g., rain → `RAINWEAR_UMBRELLA`, `HOT_FOOD_BEVERAGE`, `PHARMA_OTC_WELLNESS`, `ELECTRONICS_ACCESSORIES`, `CLEANING_HOUSEHOLD`; heat → `COLD_DRINKS_ICE_CREAM`, `PERSONAL_CARE_GROOMING`; AQI → `AIR_CARE_HEALTH`; morning → `BREAKFAST_DAIRY_RTE`, `GROCERY_ESSENTIALS`).
   - **`sports_schedule` (`0..22`):** Active/upcoming IPL, T20, and ISL matches strongly boost `SNACKS_PARTY` (`+22 max`) and `COLD_DRINKS_ICE_CREAM` / `HOT_FOOD_BEVERAGE` (`+14 max`), with secondary lifts on post-match wellness/cleanup.
   - **`road_traffic` (`-6..+16`):** High road congestion boosts home-convenience staples (`GROCERY_ESSENTIALS`, `HOT_FOOD_BEVERAGE`, `BABY_PET_CARE` up to `+16`; `ELECTRONICS_ACCESSORIES`, `BREAKFAST_DAIRY_RTE` up to `+12`), while **penalizing** `COLD_DRINKS_ICE_CREAM` by `-6.0` when `congestion_index >= 0.72` to prevent melting during rider delays.
   - **`app_clickstream` (`0..20`):** Combines rolling 15-minute category search velocity lift and add-to-cart (ATC) conversion rate (`min(20, max(0, (lift - 0.85) * 10) + atc * 14)`).
   - **`pos_market_basket` (`0..12`):** Uses Apriori 2-itemset association lift mined from context-conditioned 1st-party POS baskets (`min(12, max(0, (max_lift - 1.0) * 5.5))`). Cross-sell bundles are filtered so **both antecedent and consequent SKUs are in stock**.
   - **`nearby_events_pois` (`0..26`):** Combines nearby high-crowd venues/POIs (stadiums, malls, tech parks, concert hubs) with active Indian public holiday bonuses (up to `+22` for `SEASONAL_FESTIVAL_GIFTING`).
   - **`wms_inventory_adj` (`-100` hard block / `-12` throttle / `+4..+14` healthy & near-expiry boost):**
     - **Hard Out-of-Stock Gate:** If all 3 subgroups in a category have `available_qty == 0` (`OUT_OF_STOCK`), `wms_gate_status = "SUPPRESSED_OUT_OF_STOCK"`, `composite_score = 0.0`, and `marketing_action = "SUPPRESS_AD_OOS"`.
     - **Low-Stock Throttle:** Partial OOS with `< 30` total units applies `-12.0` (`THROTTLED_LOW_STOCK`).
     - **Overstock / Near-Expiry Priority + Margin Tie-Breaker:** Categories with perishable `OVERSTOCK_NEAR_EXPIRY` stock earn `+10.0 + margin_bonus`, and healthy stock earns `+4.0 + margin_bonus` (`margin_bonus = max(0, (avg_margin - 25) * 0.12)`).
2. **Hero Subgroup Selection (`top_subgroups`):** Within each in-stock category, the 3 subgroups are ranked by `(is_near_expiry, margin_pct, available_qty)` so ad sets automatically promote high-margin or near-expiry in-stock subgroups and their concrete variations.
3. **Marketing Action Bands:**
   - `composite_score >= 65.0` → `AGGRESSIVE_BOOST`
   - `42.0 <= composite_score < 65.0` → `TARGETED_CROSS_SELL`
   - `< 42.0` → `ORGANIC_ONLY`
   - All SKUs OOS → `SUPPRESS_AD_OOS`

---

## 5. Implemented REST API, Dashboard View 5 & Streamlined Export

### 5.1 FastAPI & Local Bridge Endpoints (`engine/routers/assortment.py`, `scripts/preview_server.py`)
| Method & Route | Auth | Purpose |
| :--- | :--- | :--- |
| `GET /api/v1/assortment/seven-pillar/{pin_code}` | Public read | Real-time 7-pillar (+ auto-discovered) waterfall breakdown, active `SignalEnvelope` stream events, calibrated dark-store stock cover, baseline vs. live conclusion diff, 6 simulation presets, and 11-connector fleet metadata. |
| `GET /api/v1/assortment/connectors` | Public read | Live registry of all 11 isolated Docker connector containers, Kafka topics, provenance tags, RAM caps, and refresh cadences. |
| `POST /api/v1/assortment/refresh-live-signals` | Public / UI | Force-refreshes live keyless web collectors (Open-Meteo 7d+2d, Google News RSS, Google Trends RSS) and returns updated 7-pillar evaluation. |
| `POST /api/v1/assortment/simulate-signal` | Public / UI | Injects a preset shock (e.g., Monsoon Flash Flood, Dengue Health Alert, IPL Thriller, Stockout Circuit Breaker, Competitor ETA Surge, or Plugin #12 Flight Delays), custom envelope, or resets to live baseline—immediately returning the before/after `conclusion_diff`. |
| `GET /api/v1/assortment/recommendations` | Public read | Ranked 13-category × 39-subcategory recommendations across a city (`city_id=ALL\|BLR\|BOM\|DEL`) or single `pin_code`, with factor breakdown, WMS gate, hero subgroups, variations, bundles & ad hooks. |
| `GET /api/v1/assortment/signals/{pin_code}` | Public read | Full 7-factor telemetry breakdown for one pin code including sports fixtures, traffic flow, clickstream trending/zero-result queries, POS basket rules, nearby POIs, and the full 39-subgroup dark-store WMS stock ledger. |
| `GET /api/v1/assortment/data-sources` | Public read | Live vs. synthetic runtime mode status across all signal feeds (including `connector_container` mapping). |
| `GET /api/v1/assortment/catalog` | Public read | Complete 13-category × 39-subcategory × product-variation catalog with MRP, margin %, and ad hooks. |
| `POST /api/v1/ingest/wms-inventory` | `X-API-Key` | Push live dark-store WMS inventory snapshots per pin code; updates live TTL override cache and publishes to `signals.wms.inventory`. |
| `POST /api/v1/ingest/clickstream` | `X-API-Key` | Push live rolling 15-minute app search & clickstream telemetry per pin code; updates live TTL override cache and publishes to `signals.app.clickstream`. |

### 5.2 Real-Time Signal-to-Conclusion Command Center (`src/components/SignalImpactWorkspace.tsx`) & Streamlit View 5
- **React/Vite Command Center (`:3000`):** Embeds `SignalImpactWorkspace` directly inside `StrategicBriefView`:
  1. **Conclusion Diff Strip:** Shows live baseline vs. post-shock winning section, score delta, stock-veto pivot banner, and 1-click `Refresh Live Web Feeds` / `Reset to Live Baseline`.
  2. **7-Pillar (+ Auto-Discovered) Contribution Waterfall:** Breaks down how Weather Momentum, Civic Disruptions, Search Trends, Market Pulse, Events/Calendar, Ops & Inventory, and ML Forecast (plus any `[Auto-Discovered]` plugin pillar) drive the active winner with tabular-nums alignment.
  3. **Real-Time Signal Injector (6 Presets):** One-click shock injection demonstrating live conclusion pivoting, `< 15%` stock-veto circuit breaker fallback, and zero-touch Plugin #12 (`flight_delays`) auto-discovery.
  4. **High-Density Stream Inspector & 11-Connector Fleet Tabs:** Filterable by provenance tag (`LIVE_WEB`, `CALENDAR_GEO`, `LIVE_DOCKER_ML`, `LIVE_DOCKER_OPS`, `CAUSAL_SYNTHETIC`) with search + empty-state reset, plus the full 11-container Docker fleet health/topic matrix.
- **Streamlit View 5 (`dashboard/views/product_assortment.py`, `:8501`):** Strictly REST-only via `dashboard/api_client.py` (Guardrail #9) with 7-factor stacked attribution, 13×39 subgroup drilldown, basket bundles, WMS ledger, and 1-click CSV/JSON exports.

### 5.3 Verification Coverage
- `tests/test_signal_connectors.py` — `SignalEnvelope` v1.0 schema, half-life decay, auto-discovered pillars, RSS parsers, `BoundedSeenCache`, and all 11 connector CLI dispatch targets.
- `tests/test_lakehouse_pipeline.py` — 13 Kafka topics, Iceberg `bronze.signal_events_raw`, ClickHouse `live_pillar_signals`, `docker-compose.yml` 11-connector isolation + dual Spark services, and `normalize_signal_row_for_clickhouse()`.
- `tests/test_seven_pillar_api.py` — Live collector caching, causal weather→market coupling, 6 preset injections (including stock-veto pivot & Plugin #12), ClickHouse row conversion, and preview/FastAPI endpoint parity.
- `src/lib/signalImpactLogic.test.ts` — TypeScript waterfall normalization, source-tag filtering, empty-state handling, and conclusion diff summaries.

---

## 6. Optional Future Roadmap (Not Yet Implemented)

The items below are intentionally deferred as optional next-phase enhancements:

1. **PostgreSQL Runtime Factor Switchboard (`factor_switches` + `sku_subgroup_catalog`):**
   - Alembic migration adding Postgres-persisted per-factor ON/OFF toggles and `weight_multiplier` (`0.00`–`2.00`), exposed via `GET/PATCH /api/v1/factors/switches`.
2. **Confluent Schema Registry & Debezium CDC:**
   - Avro/Protobuf wire schema enforcement on Kafka topics and CDC log tailing from merchant OMS/WMS PostgreSQL databases.
3. **Subgroup-Level Hysteresis & Ad Adapter Routing:**
   - Extend `AdRule` and `engine/services/hysteresis.py` to optionally pin a specific `sku_subgroup` in outbound Meta/Google webhook payloads alongside `sku_theme`.
