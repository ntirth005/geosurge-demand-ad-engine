# Document 7 (Optional Phase 2): Commercial SaaS Frontend in Next.js 16 & TypeScript

> **Repository:** `geosurge-demand-ad-engine` (**GeoSurge**)
> **Status:** Optional Post-MVP Upgrade — Aligned with **Views 0–5 + Strategic Planner** (including the **12-Source Signal Engine**, **13-Category × 39-Subcategory Taxonomy**, **Launch-Ready Ad Decision Brief**, **3-Horizon 0–48h / 7d / 30d Roadmap**, **Unit Economics & Creative Fatigue**, **Supply Chain PO Replenishment**, **Live WMS/Clickstream Ingestion**, and **Streamlined v1/v2 CSV & JSON Exports**).
> **Target Folder:** `dashboard_nextjs/` (Zero breaking changes required in `engine/`, `lakehouse/`, or `forecasting/`).

---

## 7.1 Why This Upgrade Requires Zero Backend Rewrites

Because `engine/` exposes a strict, typed OpenAPI 3.1 contract (`http://localhost:8000/openapi.json`) and CORS middleware configured via `ALLOWED_ORIGINS`, `dashboard_nextjs/` drops straight in alongside or in place of Streamlit `dashboard/` with **end-to-end compile-time type safety** across every view:

- **Core Demand, Rules, Approvals & Audit Routes (`engine/`):** `GET /api/v1/system/health`, `GET /api/v1/spikes/heatmap`, `GET /api/v1/rules`, `POST /api/v1/rules/evaluate`, `GET/POST /api/v1/approvals*`, `GET /api/v1/webhooks/logs`, `GET /api/v1/webhooks/sandbox-campaigns`, `GET /api/v1/analytics/incrementality` (UI-safe; clients never hold `X-Internal-Token`).
- **Multi-Factor Assortment, 13×39 Catalog & Strategic Planning Routes (Doc 08 + `shared/strategic_planner.py`):**
  - `GET /api/v1/assortment/recommendations?city_id=ALL|BLR|BOM|DEL&pin_code=...`
  - `GET /api/v1/assortment/signals/{pin_code}`
  - `GET /api/v1/assortment/data-sources` (covers all **12 signal sources**: 7 tactical real-time feeds + 5 strategic forward/commercial feeds)
  - `GET /api/v1/assortment/catalog` (full 13-category × 39-subcategory × product variations catalog)
  - `GET /api/v1/strategy/plan/{pin_code}` (Launch-Ready Ad Brief, 3-Horizon 48h/7d/30d Roadmap, Unit Economics & Creative Fatigue, Supply Readiness & PO Triggers, Audience CRM & Competitor Pressure — live in `scripts/preview_server.py` and ready to mount in `engine/routers/assortment.py`)

> **Security Rule (BFF Proxy for Mutating Writes):** Because all mutating `/api/v1/*` routes (`POST/PATCH/DELETE /api/v1/rules*`, `POST /api/v1/approvals/{id}/decision`, `POST /api/v1/webhooks/replay`, `POST /api/v1/ingest/orders`, `POST /api/v1/ingest/store-capacity`, **`POST /api/v1/ingest/wms-inventory`**, and **`POST /api/v1/ingest/clickstream`**) require `X-API-Key`, browser-side `openapi-fetch` MUST NEVER embed `API_WRITE_KEY` in `NEXT_PUBLIC_*` variables. Read-only `GET` queries may call FastAPI directly (or through the BFF), while **all mutating requests MUST flow through Next.js 16 Server Actions or Route Handlers (`src/app/api/geosurge/[...path]/route.ts`)** that attach server-only `process.env.API_WRITE_KEY` after validating the user's session.

---

## 7.2 Recommended Tech Stack

* **Framework:** Next.js 16 (App Router + Turbopack) + React 19 + TypeScript 5.x (`strict: true`)
* **Styling:** Tailwind CSS v4 + `shadcn/ui` (high-density operations command-center theme with tabular numerals)
* **API Client & Types:** `openapi-typescript` + `openapi-fetch` (auto-generates `src/lib/api-types.d.ts` directly from FastAPI's `/openapi.json`, paired with narrow domain unions in `src/lib/assortment-types.ts` and `src/lib/strategy-types.ts`)
* **State & Polling:** TanStack Query v5 (`refetchInterval: 15_000` for live spikes, health probes, and 12-source signal telemetry)
* **Geospatial Map:** MapLibre GL JS (`react-map-gl/maplibre`) + Deck.gl `ScatterplotLayer` / `HexagonLayer` with free OpenFreeMap / CARTO basemaps (zero Mapbox token billing)
* **Charts:** Apache ECharts (`echarts-for-react`) or Recharts for SHAP waterfalls, 7-factor stacked assortment attribution bars across 13 categories, channel budget splits, and Treatment vs. Control iROAS curves
* **Client-Side Streamlined Export:** Typed CSV & JSON export builders (`src/lib/assortment-export.ts`) supporting `geosurge.assortment_export.v1` (tactical pin assortment) and `geosurge.strategic_campaign_brief.v2` (executive ad brief + 3-horizon roadmap + PO alerts + economics CSV)

---

## 7.3 Directory Layout (`dashboard_nextjs/`)

```text
dashboard_nextjs/
├── package.json
├── next.config.ts
├── tsconfig.json
├── Dockerfile
└── src/
    ├── app/
    │   ├── layout.tsx                      # Persistent sidebar (Views 0–5 + Strategy), metro filter & live Health strip
    │   ├── api/geosurge/[...path]/route.ts # Server-side BFF proxy injecting server-only X-API-Key on writes
    │   ├── walkthrough/page.tsx            # View 0: Under the Hood — 4-Stage Live Pipeline Walkthrough
    │   ├── page.tsx                        # View 1: Live Indian Metro Geo-Heatmap + SHAP & Supply Capacity drawer
    │   ├── rules/page.tsx                  # View 2: Hysteresis Rule Builder, 13 SKU Themes & Pending Approvals Queue
    │   ├── webhooks/page.tsx               # View 3: HMAC Audit Log + Ad Sandbox Campaign Monitor
    │   ├── analytics/page.tsx              # View 4: Geo-Holdout iROAS & Welch's t-test Scorecard
    │   ├── assortment/page.tsx             # View 5: 7-Factor Signal Fusion, 13x39 Subgroups, WMS Guard & v1 Exports
    │   └── strategy/page.tsx               # Strategic Planner: Executive Ad Brief, 48h/7d/30d Roadmap, Economics, POs & v2 Exports
    ├── lib/
    │   ├── api-types.d.ts                  # Auto-generated via `npx openapi-typescript`
    │   ├── assortment-types.ts             # Canonical 13 SkuCategory x 39 SkuSubgroup & 7-factor TypeScript contracts
    │   ├── strategy-types.ts               # Canonical 5-layer Strategic Planner, Ad Brief, Economics & Supply TS contracts
    │   ├── assortment-export.ts            # Streamlined Pin CSV, Economics CSV, Metro CSV & v1/v2 Campaign JSON builders
    │   └── api-client.ts                   # Typed openapi-fetch client (reads -> FastAPI; writes -> /api/geosurge BFF)
    └── components/
        ├── PipelineWalkthroughCards.tsx    # View 0: 4-stage live telemetry & plain-English explainer strip
        ├── MetroHeatmap.tsx                # View 1: MapLibre + Deck.gl 30-pin interactive map
        ├── ShapDriverChart.tsx             # View 1: Horizontal positive/negative interventional SHAP bars
        ├── HysteresisBandSvg.tsx           # View 2: Interactive deadband threshold visual
        ├── HealthStatusPill.tsx            # Global: Polls /api/v1/system/health every 15s
        ├── DataSourceStatusMatrix.tsx      # View 5/Strategy: 12-source Live API vs. Synthetic runtime mode matrix
        ├── FactorAttributionChart.tsx      # View 5: 7-factor stacked attribution bars across 13 categories
        ├── SubgroupDrilldownTable.tsx      # View 5: 39-subgroup variations, margin %, WMS status & basket bundles
        ├── WmsStockLedger.tsx              # View 5: Filterable 39-SKU stock ledger + BFF live WMS/clickstream push
        ├── StrategicAdBriefCard.tsx        # Strategy: Executive verdict, bundle offer, channel mix & zero-sum reallocation
        ├── ThreeHorizonRoadmap.tsx         # Strategy: 0–48h Tactical / 1-Week (T+3–7d) / 1-Month (T+8–30d) board
        ├── UnitEconomicsTable.tsx          # Strategy: AOV, margin, rider surge, CAC, net contribution, iROAS & fatigue
        └── SupplyReplenishmentBoard.tsx    # Strategy: Supplier lead time, stockout day, in-transit PO & order-by alerts
```

---

## 7.4 Canonical TypeScript Contracts

### 7.4.1 Taxonomy, 7-Factor Signals & Live Ingest (`src/lib/assortment-types.ts`)

Matches `shared/schemas.py`, `shared/product_assortment.py`, and `engine/routers/{assortment,ingest}.py` verbatim:

```ts
export type CityId = "BLR" | "BOM" | "DEL";
export type CityFilter = "ALL" | CityId;

// Complete 13-category (sku_theme) taxonomy (Original 6 + 7 High-Margin Expansion Categories)
export type SkuCategory =
  | "HOT_FOOD_BEVERAGE"
  | "RAINWEAR_UMBRELLA"
  | "COLD_DRINKS_ICE_CREAM"
  | "AIR_CARE_HEALTH"
  | "SNACKS_PARTY"
  | "GROCERY_ESSENTIALS"
  | "PERSONAL_CARE_GROOMING"
  | "PHARMA_OTC_WELLNESS"
  | "ELECTRONICS_ACCESSORIES"
  | "CLEANING_HOUSEHOLD"
  | "BABY_PET_CARE"
  | "SEASONAL_FESTIVAL_GIFTING"
  | "BREAKFAST_DAIRY_RTE";

// Complete 39-subcategory (sku_subgroup) taxonomy
export type SkuSubgroup =
  // Original 6 Categories (18 Subcategories)
  | "CHAI_COFFEE_PREMIX"
  | "HOT_SNACKS_READY_MEALS"
  | "SOUPS_NOODLES_BOWLS"
  | "UMBRELLAS_WINDPROOF"
  | "RAINCOATS_PONCHOS"
  | "WATERPROOF_FOOTWEAR_GEAR"
  | "ICE_CREAM_TUBS_BARS"
  | "HYDRATION_ELECTROLYTES"
  | "SODAS_MIXERS_ENERGY"
  | "RESPIRATORY_MASKS"
  | "PURIFIERS_FILTERS"
  | "STEAM_THROAT_RELIEF"
  | "CHIPS_NACHOS_DIPS"
  | "ICE_PARTY_MIXERS"
  | "DESSERTS_BITE_SWEETS"
  | "DAIRY_BREAD_EGGS"
  | "COOKING_MEAL_KITS"
  | "FRESH_FRUITS_VEGGIES"
  // 7 High-Margin Categories (21 Subcategories)
  | "SUN_HEAT_PROTECTION"
  | "DEO_WIPES_HYGIENE"
  | "SHAVING_QUICK_GROOM"
  | "MOSQUITO_VECTOR_CARE"
  | "PAIN_FEVER_FIRST_AID"
  | "GUT_DIGESTIVE_RELIEF"
  | "CHARGING_POWER_BACKUP"
  | "BATTERIES_LIGHTING"
  | "AUDIO_MOBILE_ESSENTIALS"
  | "DISINFECTANTS_FLOOR_CARE"
  | "LAUNDRY_FABRIC_CARE"
  | "TRASH_PEST_UTILITY"
  | "DIAPERS_WIPES_BABY"
  | "BABY_FOOD_FORMULA"
  | "PET_FOOD_TREATS"
  | "POOJA_RITUAL_KITS"
  | "SWEETS_CHOCOLATE_BOXES"
  | "GREETING_WRAP_PARTY"
  | "CEREALS_OATS_GRANOLA"
  | "SPREADS_JAMS_HONEY"
  | "COLD_BREW_PROTEIN_SHAKES";

export type MarketingAction =
  | "AGGRESSIVE_BOOST"
  | "TARGETED_CROSS_SELL"
  | "ORGANIC_ONLY"
  | "SUPPRESS_AD_OOS";

export type WmsGateStatus =
  | "HEALTHY_STOCK"
  | "BOOST_OVERSTOCK_NEAR_EXPIRY"
  | "THROTTLED_LOW_STOCK"
  | "SUPPRESSED_OUT_OF_STOCK";

export type StockStatus =
  | "HEALTHY"
  | "LOW_STOCK"
  | "OVERSTOCK_NEAR_EXPIRY"
  | "OUT_OF_STOCK";

export interface FactorBreakdown {
  weather_aqi: number;
  sports_schedule: number;
  road_traffic: number;
  app_clickstream: number;
  pos_market_basket: number;
  nearby_events_pois: number;
  wms_inventory_adj: number;
}

export interface SubgroupSnapshot {
  sku_subgroup: SkuSubgroup;
  sku_id: string;
  sku_name: string;
  variations: string[];
  stock_status: StockStatus;
  available_qty: number;
  margin_pct: number;
}

export interface MarketBasketRule {
  antecedent_sku: string;
  antecedent_name: string;
  antecedent_category: SkuCategory;
  consequent_sku: string;
  consequent_name: string;
  consequent_category: SkuCategory;
  support: number;
  confidence: number;
  lift: number;
}

export interface ProductRangeRecommendation {
  sku_category: SkuCategory;
  composite_score: number;
  avg_margin_pct: number;
  marketing_action: MarketingAction;
  wms_gate_status: WmsGateStatus;
  available_units: number;
  near_expiry_units: number;
  factor_breakdown: FactorBreakdown;
  top_subgroups: SubgroupSnapshot[];
  recommended_bundles: MarketBasketRule[];
  trending_queries: string[];
  suggested_ad_headline: string;
}

export interface WmsInventorySkuRow {
  sku_id: string;
  sku_name: string;
  sku_category: SkuCategory;
  sku_subgroup: SkuSubgroup;
  variations: string[];
  available_qty: number;
  reserved_qty: number;
  days_of_cover: number;
  hours_to_expiry: number | null;
  margin_pct: number;
  stock_status: StockStatus;
  data_source: string;
}

export interface PinAssortmentResponse {
  pin_code: string;
  city_id: CityId;
  zone_name: string;
  cohort: "TREATMENT" | "CONTROL";
  evaluated_at_utc: string;
  demand_spike_score?: number;
  taxonomy_summary: {
    total_categories: number;
    total_subgroups: number;
    total_variations: number;
  };
  recommended_primary_range: SkuCategory;
  recommended_primary_subgroup: SkuSubgroup;
  recommended_marketing_action: MarketingAction;
  recommendations: ProductRangeRecommendation[];
  signals: {
    weather_aqi: { precip_mm: number; apparent_temp_c: number; us_aqi: number };
    sports_schedule: { data_source: string; sports_intensity: number; active_matches: Record<string, unknown>[] };
    road_traffic: {
      data_source: string;
      traffic_level: string;
      current_speed_kmh: number;
      free_flow_speed_kmh: number;
      congestion_index: number;
      travel_time_ratio: number;
      estimated_rider_delay_min: number;
    };
    wms_summary: {
      total_skus: number;
      out_of_stock_skus: number;
      low_stock_skus: number;
      overstock_near_expiry_skus: number;
      data_source: string;
    };
    pos_market_basket: { top_rules_count: number; top_rules: MarketBasketRule[]; data_source: string };
    app_clickstream: {
      data_source: string;
      total_searches_15m: number;
      trending_queries: Record<string, unknown>[];
      zero_result_queries: Record<string, unknown>[];
    };
    nearby_events_pois: { data_source: string; nearby_intensity: number; nearby_pois: Record<string, unknown>[] };
  };
  wms_inventory_skus?: WmsInventorySkuRow[];
  // Enriched strategic summary fields (returned when strategic planner is attached)
  strategic_verdict?: import("./strategy-types").StrategicVerdict;
  primary_offer_title?: string;
  daily_budget_inr?: number;
  expected_net_profit_inr?: number;
  strategic_plan?: import("./strategy-types").StrategicPlanResponse;
}

// BFF-proxied live webhook ingest contracts (POST /api/v1/ingest/*)
export interface WmsInventoryIngestRequest {
  pin_code: string;
  source?: string;
  items: {
    sku_id: string;
    available_qty: number;
    reserved_qty?: number;
    days_of_cover?: number;
    hours_to_expiry?: number | null;
  }[];
}

export interface ClickstreamIngestRequest {
  pin_code: string;
  window_minutes?: number;
  source?: string;
  total_searches_window: number;
  trending_queries: {
    query: string;
    sku_category: SkuCategory;
    searches_15m: number;
    velocity_lift: number;
    add_to_cart_rate: number;
  }[];
  zero_result_queries?: Record<string, unknown>[];
}

// Streamlined Tactical Export Contract v1 (Streamlit View 5)
export interface AssortmentExportPayloadV1 {
  schema_version: "geosurge.assortment_export.v1";
  evaluated_at_utc: string;
  pin_code: string;
  city_id: CityId;
  zone_name: string;
  recommended_primary_range: SkuCategory;
  recommended_primary_subgroup: SkuSubgroup;
  recommended_marketing_action: MarketingAction;
  suppressed_oos_categories: SkuCategory[];
  actionable_campaigns: Pick<
    ProductRangeRecommendation,
    | "sku_category"
    | "composite_score"
    | "marketing_action"
    | "wms_gate_status"
    | "suggested_ad_headline"
    | "top_subgroups"
    | "recommended_bundles"
    | "trending_queries"
  >[];
}
```

### 7.4.2 Strategic Planner, Unit Economics, Supply PO & v2 Export (`src/lib/strategy-types.ts`)

Matches `shared/strategic_planner.py` (`build_strategic_plan_for_pin`) and `scripts/preview_server.py` (`GET /api/v1/strategy/plan/{pin_code}`):

```ts
import type { CityId, SkuCategory, SkuSubgroup } from "./assortment-types";

export type StrategicVerdict =
  | "LAUNCH_NOW"
  | "SWAP_CREATIVE_THEN_LAUNCH"
  | "HOLD_MARGIN_NEGATIVE"
  | "RESTOCK_FIRST"
  | "HOLD_CONTROL_COHORT";

export type CreativeFatigueStatus = "FRESH" | "MONITOR" | "FATIGUED";

export type SupplyReadinessStatus =
  | "READY"
  | "PRE_STOCK_SOON"
  | "URGENT_PO_REQUIRED"
  | "STOCKOUT_BLOCKED";

export type CrmFatigueGuardrailStatus = "HEALTHY_HEADROOM" | "CAP_NEAR";

export type SuppressedGuardrail =
  | "WMS_OOS"
  | "NEGATIVE_NET_MARGIN"
  | "CREATIVE_FATIGUE";

export interface ChannelAllocation {
  channel: string;
  share_pct: number;
  tactic: string;
  budget_inr: number;
}

export interface ZeroSumReallocation {
  sku_category: SkuCategory;
  composite_score: number;
  action: "PAUSE_PAID_BIDS" | "TRIM_DAILY_CAP";
  reallocated_inr: number;
  reason: string;
}

export interface StrategicAdBrief {
  campaign_name: string;
  verdict: StrategicVerdict;
  verdict_label: string;
  cohort: "TREATMENT" | "CONTROL";
  primary_category: SkuCategory;
  primary_subgroup: SkuSubgroup | "";
  composite_score: number;
  headline: string;
  bundle_offer: {
    title: string;
    offer_price_inr: number;
    savings_inr: number;
    [key: string]: unknown;
  };
  why_now: string;
  target_audience: string;
  audience_detail: string;
  eligible_push_reach: number;
  eligible_whatsapp_reach: number;
  flight_window_hours: number;
  daily_budget_inr: number;
  shadow_recommended_budget_inr: number;
  expected_net_profit_inr: number;
  projected_iroas: number;
  net_contribution_per_order_inr: number;
  projected_incremental_orders: number;
  creative_fatigue_status: CreativeFatigueStatus;
  creative_action: string;
  supply_status: SupplyReadinessStatus;
  days_until_stockout: number;
  channel_mix: ChannelAllocation[];
  zero_sum_reallocation: ZeroSumReallocation[];
  runner_up: {
    sku_category: SkuCategory;
    composite_score: number;
    headline: string;
    net_contribution_per_order_inr: number;
    role: string;
  } | null;
  suppressed_decisions: {
    sku_category: SkuCategory;
    guardrail: SuppressedGuardrail;
    detail: string;
  }[];
}

export interface ForwardHorizonCatalyst {
  horizon: "7D" | "30D";
  lead_category: SkuCategory;
  target_categories: SkuCategory[];
  budget_multiplier: number;
  reserved_budget_inr: number;
  supply_readiness: SupplyReadinessStatus;
  recommended_po_qty: number;
  order_by_date_ist: string;
  [key: string]: unknown;
}

export interface StrategicHorizons {
  now_48h: {
    label: string;
    objective: string;
    active_campaign: string;
    verdict_label: string;
    budget_inr: number;
    expected_net_profit_inr: number;
    immediate_actions: string[];
  };
  week_1: {
    label: string;
    objective: string;
    catalyst_count: number;
    reserved_budget_inr: number;
    urgent_po_categories: number;
    items: ForwardHorizonCatalyst[];
  };
  month_1: {
    label: string;
    objective: string;
    catalyst_count: number;
    reserved_budget_inr: number;
    prestock_categories: number;
    items: ForwardHorizonCatalyst[];
  };
}

export interface EconomicsAndFatigueRow {
  sku_category: SkuCategory;
  composite_score: number;
  aov_inr: number;
  gross_margin_pct: number;
  promo_discount_inr: number;
  rider_cost_inr: number;
  blended_cac_inr: number;
  net_contribution_per_order_inr: number;
  expected_net_profit_inr: number;
  projected_iroas: number;
  ctr_7d_pct: number;
  cvr_7d_pct: number;
  frequency_7d: number;
  fatigue_status: CreativeFatigueStatus;
  creative_action: string;
  supply_status: SupplyReadinessStatus;
}

export interface SupplyReadinessRow {
  sku_category: SkuCategory;
  readiness_status: SupplyReadinessStatus;
  days_until_stockout: number;
  recommended_po_qty: number;
  order_by_date_ist: string;
  [key: string]: unknown;
}

export interface StrategicPlanResponse {
  pin_code: string;
  city_id: CityId;
  zone_name: string;
  cohort: "TREATMENT" | "CONTROL";
  evaluated_at_utc: string;
  ad_brief: StrategicAdBrief;
  horizons: StrategicHorizons;
  economics_and_fatigue: EconomicsAndFatigueRow[];
  supply_readiness: SupplyReadinessRow[];
  audience_and_competition: {
    eligible_push_users: number;
    eligible_whatsapp_users: number;
    fatigue_guardrail_status: CrmFatigueGuardrailStatus;
    [key: string]: unknown;
  };
}

// Streamlined Strategic Campaign Brief Export Contract v2
export interface StrategicCampaignBriefExportV2 {
  schema_version: "geosurge.strategic_campaign_brief.v2";
  evaluated_at_utc: string;
  pin_code: string;
  city_id: CityId;
  zone_name: string;
  ad_brief: StrategicAdBrief;
  horizons: StrategicHorizons;
  supply_alerts: SupplyReadinessRow[];
}
```

---

## 7.5 Type-Generation, Preview Mode & Integration Workflow

1. **Generate Strict TypeScript Contracts from FastAPI:**
   ```bash
   cd dashboard_nextjs
   npx openapi-typescript http://localhost:8000/openapi.json -o src/lib/api-types.d.ts
   ```
   *(Any future optional endpoints from Doc 08 Section 6—such as `GET/PATCH /api/v1/factors/switches`—automatically flow into `api-types.d.ts` on re-generation and route writes through the same `/api/geosurge/[...path]` BFF proxy.)*
2. **Add Optional Docker Profile (`ui-nextjs`):**
   Add service `dashboard-nextjs` on host port `3000` (`mem_limit: 512m`) under profile `ui-nextjs` in `docker-compose.yml` with `NEXT_PUBLIC_API_BASE_URL=http://localhost:8000`, server-only `ENGINE_INTERNAL_URL=http://engine:8000`, and server-only `API_WRITE_KEY=${API_WRITE_KEY}` (never prefixed with `NEXT_PUBLIC_`).
   *(Note: Outside Docker, `npm run dev` at the repository root launches `scripts/preview_server.py` on port `3000` for zero-dependency live testing of the 12-source strategic planner, 13×39 taxonomy, and v2 exports.)*
3. **Zero-Cost Cloud Hosting (Vercel):**
   Connect `dashboard_nextjs/` as Root Directory on Vercel Hobby tier, set `NEXT_PUBLIC_API_BASE_URL` and server-only `API_WRITE_KEY` in Vercel Environment Variables pointing to your Cloud Path A (Caddy HTTPS) or Path B (Render FastAPI) URL, and add the Vercel domain to `ALLOWED_ORIGINS` in `engine/.env`.
