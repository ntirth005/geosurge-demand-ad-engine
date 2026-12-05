# GeoSurge Doc 08 — Multi-Factor Product Assortment, 13×39 SKU Subgroup Taxonomy & Signal Fusion Architecture

> **Implementation Status:** **Implemented & Verified** across `shared/`, `ingestion/`, `infra/kafka/`, `engine/`, `dashboard/`, and `tests/`, strictly obeying all 10 Hard Architectural Guardrails in `AGENT.md` (Option B layout, UTC storage with `Asia/Kolkata` window logic, hard Control-cohort isolation, and strictly REST-only Streamlit UI).
>
> Optional database-backed runtime factor switches and Spark Bronze/Silver/Gold expansion for the 5 new Kafka topics are clearly separated in **Section 6 (Optional Future Roadmap)**.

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

## 2. Implemented End-to-End Architecture

All 5 new multi-factor ingestion connectors are wired alongside the 4 frozen core Kafka topics (`weather.raw.hourly`, `events.local.feed`, `orders.pos.stream`, `dlq.ingestion.errors`) inside `ingestion/runner.py` (gated by `ENABLE_MULTI_FACTOR_CONNECTORS=true` in `.env.example`) and registered in `infra/kafka/init_topics.sh`.

```text
  External Live APIs (Optional Keys)            1st-Party Webhooks (X-API-Key)
  • Open-Meteo (Weather/AQI)                    • POST /api/v1/ingest/orders (POS)
  • CricketData / TheSportsDB / Football-Data   • POST /api/v1/ingest/wms-inventory
  • TomTom v4 / HERE v7 (Traffic)               • POST /api/v1/ingest/clickstream
  • Nager.Date / Ticketmaster / OSM Overpass                   │
                       │                                       │
                       ▼                                       ▼
        ingestion/runner.py (5 New + 3 Core)     engine/services/assortment_service.py
        • sports_schedule_poller.py              • Live TTL Override Cache (WMS & Clickstream)
        • traffic_poller.py                      • 10-Min External API Response Cache
        • wms_inventory_feeder.py                • Deterministic Synthetic Fallback
        • clickstream_simulator.py                             │
        • nearby_events_poller.py                              ▼
                       │                         shared/product_assortment.py
                       ▼                         (Pure Stdlib 7-Factor Scoring Engine)
          Apache Kafka 4.4.0 (UTC)               • 13 Categories x 39 Subcategories
          Core: weather.raw.hourly               • Apriori Market-Basket Lift Miner
                events.local.feed                • Hard WMS OOS Gate + Near-Expiry Boost
                orders.pos.stream                              │
                dlq.ingestion.errors                           ▼
          New:  signals.sports.schedule          FastAPI (`engine/routers/assortment.py`)
                signals.road.traffic             • GET /api/v1/assortment/recommendations
                signals.wms.inventory            • GET /api/v1/assortment/signals/{pin_code}
                signals.app.clickstream          • GET /api/v1/assortment/data-sources
                signals.nearby.pois              • GET /api/v1/assortment/catalog
                                                               │
                                                               ▼ (Strictly REST-only, Guardrail #9)
                                                 Streamlit View 5 (`dashboard/views/product_assortment.py`)
                                                 • 7-Factor Feed Status Matrix & Attribution Chart
                                                 • 13x39 Subcategory & Variation Drilldown
                                                 • Basket Bundles, Clickstream, Sports/Traffic/POIs, WMS Ledger
                                                 • Streamlined 1-Click CSV & Ad-Ready JSON Exports
```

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

### 5.1 FastAPI Endpoints (`engine/routers/assortment.py` & `engine/routers/ingest.py`)
| Method & Route | Auth | Purpose |
| :--- | :--- | :--- |
| `GET /api/v1/assortment/recommendations` | Public read | Ranked 13-category × 39-subcategory recommendations across a city (`city_id=ALL\|BLR\|BOM\|DEL`) or single `pin_code`, with factor breakdown, WMS gate, hero subgroups, variations, bundles & ad hooks. |
| `GET /api/v1/assortment/signals/{pin_code}` | Public read | Full 7-factor telemetry breakdown for one pin code including sports fixtures, traffic flow, clickstream trending/zero-result queries, POS basket rules, nearby POIs, and the full 39-subgroup dark-store WMS stock ledger. |
| `GET /api/v1/assortment/data-sources` | Public read | Live vs. synthetic runtime mode status across all 7 signal feeds (reflecting configured `.env` keys and active live webhook overrides). |
| `GET /api/v1/assortment/catalog` | Public read | Complete 13-category × 39-subcategory × product-variation catalog with MRP, margin %, and ad hooks. |
| `POST /api/v1/ingest/wms-inventory` | `X-API-Key` | Push live dark-store WMS inventory snapshots per pin code; updates the in-memory live TTL override cache (`assortment_service.py`) and publishes to `signals.wms.inventory` when Kafka is connected. |
| `POST /api/v1/ingest/clickstream` | `X-API-Key` | Push live rolling 15-minute app search & clickstream telemetry per pin code; updates the live TTL override cache and publishes to `signals.app.clickstream`. |

### 5.2 Streamlit Command Center View 5 & Streamlined Export (`dashboard/views/product_assortment.py`)
- Strictly REST-only via `dashboard/api_client.py` (Guardrail #9 — zero DB/ML imports).
- **Interactive Modules:**
  1. Collapsible **7-Factor Live API vs. Synthetic Status Matrix**.
  2. **Pin-Code KPI Strip** (Primary `sku_theme` + `sku_subgroup`, Marketing Action, Road Traffic Level & Rider Delay, 39-SKU WMS OOS/Near-Expiry Guard).
  3. **7-Factor Stacked Attribution Bar Chart** across all 13 categories.
  4. **5 Deep-Dive Tabs:** Ranked Product Ranges & Subcategory/Variation Drilldown, POS Market Basket Bundles, App Search & Clickstream (Trending + Zero-Result Queries), Sports/Traffic/Nearby POIs, and Filterable 39-Subgroup WMS Stock Ledger.
  5. **Streamlined 1-Click Export Bar:**
     - **Pin Assortment Report (CSV):** Flat table of all 13 ranked categories, composite scores, factor attribution columns, WMS gate statuses, top `sku_subgroup`, hero variations, and suggested ad headlines.
     - **Ad-Ready Campaign Payload (JSON):** Structured JSON bundle containing the selected pin's actionable ranges (`AGGRESSIVE_BOOST` / `TARGETED_CROSS_SELL`), suppressed OOS categories, hero subgroups/variations, cross-sell bundles, and signal provenance for direct handoff to ad platforms or downstream pipelines.
     - **Metro City-Wide Summary (CSV):** All pin codes in the active metro filter (`ALL` / `BLR` / `BOM` / `DEL`) with primary category, primary subgroup, marketing action, and top score.

### 5.3 Verification Coverage (`tests/test_multi_factor_assortment.py`)
- Verifies all 13 categories × 39 subcategories & variations, live external API response parsers (CricketData, TheSportsDB, TomTom v4, HERE v7, Nager.Date, Ticketmaster, Overpass), context-conditioned market-basket mining & ranking, strict WMS out-of-stock suppression & near-expiry prioritization, collision-free POS adapter keyword classification across all 13 categories, and Guardrail #9 AST import isolation in `dashboard/`.

---

## 6. Optional Future Roadmap (Not Yet Implemented)

The items below are intentionally deferred as optional next-phase enhancements and are **not** currently deployed:

1. **PostgreSQL Runtime Factor Switchboard (`factor_switches` + `sku_subgroup_catalog`):**
   - Alembic migration `0002` adding Postgres-persisted per-factor ON/OFF toggles (`weather_precip`, `weather_heat`, `air_quality`, `sports_schedule`, `road_traffic`, `wms_inventory`, `pos_basket_affinity`, `clickstream_search`, `nearby_events_pois`) and `weight_multiplier` (`0.00`–`2.00`), exposed via `GET/PATCH /api/v1/factors/switches`.
   - Counterfactual feature masking inside `forecasting/score.py` so disabling a factor zeroes its LightGBM `spike_score` & SHAP bar without retraining.
2. **Lakehouse & ClickHouse Expansion for the 5 New Kafka Topics:**
   - Extend `lakehouse/stream_kafka_to_bronze.py` and `batch_medallion_silver_gold.py` to land `signals.sports.schedule`, `signals.road.traffic`, `signals.wms.inventory`, `signals.app.clickstream`, and `signals.nearby.pois` into Iceberg Bronze/Silver/Gold + weekly Spark FP-Growth `gold.sku_basket_affinity`.
   - Add ClickHouse `ReplacingMergeTree` hot tables (`hot_clickstream_5m`, `hot_wms_inventory`) following Guardrail #3 (no streaming stream-to-stream joins).
3. **Subgroup-Level Hysteresis & Ad Adapter Routing:**
   - Extend `AdRule` and `engine/services/hysteresis.py` to optionally pin a specific `sku_subgroup` in outbound Meta/Google webhook payloads alongside `sku_theme`.
