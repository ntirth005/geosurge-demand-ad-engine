export type CityId = 'BLR' | 'BOM' | 'DEL';
export type CityFilter = 'ALL' | CityId;
export type Cohort = 'TREATMENT' | 'CONTROL';
export type PinState = 'IDLE' | 'BOOST_ACTIVE' | 'COOLDOWN';
export type ExecutionMode = 'AUTONOMOUS' | 'APPROVAL_REQUIRED' | 'SHADOW';
export type PlatformScope = 'BOTH' | 'META' | 'GOOGLE';
export type DriverFilter = 'ANY' | 'RAIN' | 'HEAT' | 'AQI' | 'EVENT';
export type DriverCategory = 'RAIN' | 'HEAT' | 'AQI' | 'EVENT' | 'NONE';

export type SkuCategory =
  | 'HOT_FOOD_BEVERAGE'
  | 'RAINWEAR_UMBRELLA'
  | 'COLD_DRINKS_ICE_CREAM'
  | 'AIR_CARE_HEALTH'
  | 'SNACKS_PARTY'
  | 'GROCERY_ESSENTIALS'
  | 'PERSONAL_CARE_GROOMING'
  | 'PHARMA_OTC_WELLNESS'
  | 'ELECTRONICS_ACCESSORIES'
  | 'CLEANING_HOUSEHOLD'
  | 'BABY_PET_CARE'
  | 'SEASONAL_FESTIVAL_GIFTING'
  | 'BREAKFAST_DAIRY_RTE';

export type StrategicVerdict =
  | 'LAUNCH_NOW'
  | 'SWAP_CREATIVE_THEN_LAUNCH'
  | 'HOLD_MARGIN_NEGATIVE'
  | 'RESTOCK_FIRST'
  | 'HOLD_CONTROL_COHORT';

export type CreativeFatigueStatus = 'FRESH' | 'MONITOR' | 'FATIGUED';

export type SupplyReadinessStatus =
  | 'READY'
  | 'PRE_STOCK_SOON'
  | 'URGENT_PO_REQUIRED'
  | 'STOCKOUT_BLOCKED';

export interface ShapDriver {
  feature: string;
  driver?: string;
  category?: string;
  shap_impact: number;
  value?: number | string;
}

export interface PinHeatmapRow {
  pin_code: string;
  city_id: CityId;
  zone_name: string;
  lat: number;
  lon: number;
  cohort: Cohort;
  forecast_hour_utc: string;
  predicted_orders: number;
  counterfactual_baseline_orders: number;
  exogenous_lift_pct: number;
  spike_score: number;
  recommended_multiplier: number;
  primary_driver: string;
  primary_driver_category: DriverCategory;
  scoring_mode: 'LGBM' | 'COLD_START_PRIOR';
  model_version: string;
  temp_c: number;
  precip_mm: number;
  us_aqi: number;
  event_intensity: number;
  current_state: PinState;
  active_multiplier: number;
  active_sku_theme: string | null;
  top_drivers: ShapDriver[];
  hot_orders_15m: number;
  live_capacity_utilization_pct: number;
  live_rider_eta_min: number;
  is_store_unserviceable: boolean;
  daily_committed_spend_inr?: number;
  daily_cap_inr?: number;
}

export interface GeoHeatmapResponse {
  generated_at_utc: string;
  pins: PinHeatmapRow[];
}

export interface AdRule {
  rule_id: string;
  name: string;
  city_id: CityFilter;
  pin_code: string | null;
  platform: PlatformScope;
  driver_filter: DriverFilter;
  target_sku_theme: string;
  execution_mode: ExecutionMode;
  approval_ttl_minutes: number;
  trigger_threshold: number;
  reset_threshold: number;
  cooldown_minutes: number;
  max_multiplier: number;
  priority: number;
  is_enabled: boolean;
  created_at_utc: string;
}

export interface AdRuleCreatePayload {
  name: string;
  city_id: CityFilter;
  pin_code: string | null;
  platform: PlatformScope;
  driver_filter: DriverFilter;
  target_sku_theme: string;
  execution_mode: ExecutionMode;
  approval_ttl_minutes: number;
  trigger_threshold: number;
  reset_threshold: number;
  cooldown_minutes: number;
  max_multiplier: number;
  priority: number;
  is_enabled: boolean;
}

export interface RuleEvaluateSummary {
  evaluated_pins: number;
  boosts_started: number;
  boosts_reset: number;
  approvals_queued: number;
  suppressed_control: number;
  suppressed_supply: number;
  suppressed_budget: number;
  shadow_simulated: number;
}

export interface PendingBoostApproval {
  approval_id: string;
  rule_id: string | null;
  pin_code: string;
  city_id: CityId;
  zone_name: string;
  platform: PlatformScope;
  sku_theme: string;
  spike_score: number;
  proposed_multiplier: number;
  primary_driver: string;
  projected_hourly_spend_inr: number;
  status: 'PENDING' | 'APPROVED' | 'REJECTED' | 'EXPIRED';
  created_at_utc: string;
  expires_at_utc: string;
  decided_by?: string | null;
}

export interface WebhookAuditItem {
  log_id: string;
  idempotency_key: string;
  pin_code: string;
  city_id: CityId;
  cohort: Cohort;
  rule_id: string | null;
  platform: string;
  sku_theme: string;
  action:
    | 'BOOST_START'
    | 'BOOST_RESET'
    | 'SUPPRESSED_CONTROL'
    | 'SUPPRESSED_BUDGET_CAP'
    | 'SUPPRESSED_SUPPLY_CONSTRAINED'
    | 'SHADOW_SIMULATED'
    | 'APPROVAL_PENDING';
  spike_score: number;
  applied_multiplier: number;
  request_payload: Record<string, unknown>;
  hmac_signature: string | null;
  http_status: number | null;
  response_body: Record<string, unknown> | null;
  attempt_count: number;
  delivery_status: 'DELIVERED' | 'SUPPRESSED' | 'PENDING' | 'FAILED';
  latency_ms: number | null;
  created_at_utc: string;
}

export interface WebhookLogsResponse {
  total: number;
  items: WebhookAuditItem[];
}

export interface SandboxCampaign {
  campaign_key: string;
  platform: 'META' | 'GOOGLE';
  pin_code: string;
  external_adset_id: string;
  sku_theme: string;
  base_budget_paise: number;
  current_budget_paise: number;
  current_multiplier: number;
  last_idempotency_key: string | null;
  last_signature_verified: boolean;
  updated_at_utc: string;
}

export interface IncrementalityCityRow {
  city_id: CityId;
  treatment_gmv: number;
  control_gmv: number;
  incremental_gmv: number;
  incremental_ad_spend: number;
  iroas: number;
  lift_pct: number;
  t_stat: number | null;
  p_value: number | null;
  is_significant: boolean;
  treatment_pin_count: number;
  control_pin_count: number;
}

export interface IncrementalitySeriesPoint {
  hour_utc: string;
  cohort: Cohort;
  gmv_inr: number;
  orders: number;
  ad_spend_inr: number;
}

export interface ForecastVsActualRow {
  date_ist: string;
  ad_spend_inr: number;
  predicted_net_profit_inr: number;
  actual_net_profit_inr: number;
  accuracy_pct: number;
}

export interface LaunchedCampaign {
  launch_id: string;
  pin_code: string;
  city_id: CityId;
  zone_name: string;
  campaign_name: string;
  primary_category: string;
  offer_title: string;
  creative_variant: 'A' | 'B';
  headline: string;
  daily_budget_inr: number;
  expected_net_profit_inr: number;
  channels: string[];
  reach_users: number;
  status: 'LIVE' | 'PAUSED';
  launched_at_utc: string;
}

export interface IncrementalityResponse {
  city_id: CityFilter;
  window_days: number;
  treatment_gmv: number;
  control_gmv: number;
  incremental_gmv: number;
  incremental_ad_spend: number;
  iroas: number;
  lift_pct: number;
  t_stat: number | null;
  p_value: number | null;
  is_significant: boolean;
  treatment_pin_count: number;
  control_pin_count: number;
  by_city: IncrementalityCityRow[];
  hourly_series: IncrementalitySeriesPoint[];
  forecast_vs_actual?: ForecastVsActualRow[];
}

export interface ServiceProbe {
  status: 'healthy' | 'degraded' | 'unhealthy' | 'skipped';
  latency_ms?: number;
  topics?: number;
  brokers?: number;
  hot_orders_rows?: number;
  mode?: string;
  reason?: string;
  error?: string;
}

export interface SystemHealthResponse {
  overall_status: 'healthy' | 'degraded' | 'unhealthy';
  deployment_mode: string;
  analytics_backend: string;
  engine_source?: 'fastapi_proxy' | 'ts_local_hybrid';
  services: Record<string, ServiceProbe>;
  latest_score_age_sec: number | null;
}

/* --- Assortment & Strategic Planner Contracts (Preview Server + Doc 7) --- */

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
  sku_subgroup: string;
  sku_id: string;
  sku_name: string;
  variations: string[];
  stock_status: string;
  available_qty: number;
  margin_pct: number;
}

export interface MarketBasketRule {
  antecedent_sku: string;
  antecedent_name: string;
  antecedent_category: string;
  consequent_sku: string;
  consequent_name: string;
  consequent_category: string;
  support: number;
  confidence: number;
  lift: number;
}

export interface ProductRangeRecommendation {
  sku_category: string;
  composite_score: number;
  avg_margin_pct: number;
  marketing_action: string;
  wms_gate_status: string;
  available_units: number;
  near_expiry_units: number;
  factor_breakdown: FactorBreakdown;
  top_subgroups: SubgroupSnapshot[];
  recommended_bundles: MarketBasketRule[];
  trending_queries: string[];
  suggested_ad_headline: string;
  real_signal_score?: number;
  expected_demand_lift_pct?: number;
  recommended_budget_multiplier?: number;
  recommended_stock_buffer_pct?: number;
}

export interface ChannelAllocation {
  channel: string;
  share_pct: number;
  tactic: string;
  budget_inr: number;
}

export interface ZeroSumReallocation {
  sku_category: string;
  composite_score: number;
  action: string;
  reallocated_inr: number;
  reason: string;
}

export interface ReallocationPctSource {
  sku_category: string;
  real_signal_score: number;
  shift_pct: number;
  action: string;
  reason: string;
}

export interface StrategicAdBrief {
  campaign_name: string;
  decision_mode?: 'LIVE_REAL_SIGNALS_ONLY' | string;
  verdict: StrategicVerdict;
  verdict_label: string;
  cohort: Cohort;
  primary_category: string;
  primary_subgroup: string;
  composite_score: number;
  real_signal_score?: number;
  expected_demand_lift_pct?: number;
  recommended_budget_multiplier?: number;
  budget_shift_pct?: number;
  stock_buffer_pct?: number;
  section_why_now?: string;
  signal_provenance?: string[];
  reallocation_pct_sources?: ReallocationPctSource[];
  headline: string;
  variant_b_headline?: string;
  bundle_offer: {
    title: string;
    hero_sku?: string;
    mrp_inr?: number;
    offer_price_inr: number;
    savings_inr: number;
  };
  why_now: string;
  target_audience: string;
  audience_detail: string;
  eligible_push_reach: number;
  eligible_whatsapp_reach: number;
  flight_window_hours: number;
  daily_budget_inr: number;
  base_daily_budget_inr?: number;
  reallocated_budget_inr?: number;
  shadow_recommended_budget_inr: number;
  expected_net_profit_inr: number;
  projected_iroas: number;
  net_contribution_per_order_inr: number;
  projected_incremental_orders: number;
  pnl_breakdown?: {
    projected_revenue_inr: number;
    projected_cogs_inr: number;
    projected_promo_inr: number;
    projected_rider_inr: number;
    ad_spend_inr: number;
    net_profit_inr: number;
  };
  delivery_eta_min?: number;
  creative_fatigue_status: CreativeFatigueStatus;
  creative_action: string;
  supply_status: SupplyReadinessStatus;
  days_until_stockout: number;
  on_hand_units?: number;
  channel_mix: ChannelAllocation[];
  zero_sum_reallocation: ZeroSumReallocation[];
  runner_up: {
    sku_category: string;
    composite_score: number;
    real_signal_score?: number;
    expected_demand_lift_pct?: number;
    headline: string;
    net_contribution_per_order_inr: number;
    role: string;
  } | null;
  suppressed_decisions: {
    sku_category: string;
    guardrail: string;
    detail: string;
  }[];
}

export interface ForwardHorizonCatalyst {
  horizon: '7D' | '30D';
  title: string;
  catalyst_type: string;
  start_date_ist: string;
  days_away: number;
  lead_category: string;
  target_categories: string[];
  budget_multiplier: number;
  reserved_budget_inr: number;
  supply_readiness: SupplyReadinessStatus;
  recommended_po_qty: number;
  order_by_date_ist: string;
  prep_action: string;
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
  sku_category: string;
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
  sku_category: string;
  readiness_status: SupplyReadinessStatus;
  on_hand_units: number;
  in_transit_po_units: number;
  supplier_lead_days: number;
  projected_demand_7d: number;
  projected_demand_30d: number;
  days_until_stockout: number;
  recommended_po_qty: number;
  order_by_date_ist: string;
}

export interface AudienceAndCompetition {
  total_active_local_users: number;
  eligible_push_users: number;
  eligible_whatsapp_users: number;
  avg_pushes_sent_7d: number;
  max_pushes_cap_7d: number;
  fatigue_guardrail_status: string;
  competitive_pressure: string;
  recommended_counter_tactic: string;
  cohorts: {
    cohort_name: string;
    users: number;
    push_eligible_pct: number;
    avg_aov_inr: number;
    recommended_channel: string;
  }[];
  competitors: {
    competitor: string;
    active_promo_level: string;
    avg_discount_pct: number;
    delivery_eta_min: number;
    focus_category: string;
  }[];
}

export interface StrategicPlanResponse {
  pin_code: string;
  city_id: CityId;
  zone_name: string;
  cohort: Cohort;
  evaluated_at_utc: string;
  ad_brief: StrategicAdBrief;
  horizons: StrategicHorizons;
  economics_and_fatigue: EconomicsAndFatigueRow[];
  supply_readiness: SupplyReadinessRow[];
  audience_and_competition: AudienceAndCompetition;
}

export interface PinAssortmentResponse {
  pin_code: string;
  city_id: CityId;
  zone_name: string;
  cohort: Cohort;
  lat?: number;
  lon?: number;
  evaluated_at_utc: string;
  recommended_primary_range: string;
  recommended_primary_subgroup: string;
  recommended_marketing_action: string;
  recommendations: ProductRangeRecommendation[];
  strategic_verdict?: StrategicVerdict;
  strategic_primary_category?: string;
  real_signal_score?: number;
  expected_demand_lift_pct?: number;
  recommended_budget_multiplier?: number;
  budget_shift_pct?: number;
  stock_buffer_pct?: number;
  primary_offer_title?: string;
  daily_budget_inr?: number;
  expected_net_profit_inr?: number;
  strategic_plan?: StrategicPlanResponse;
  signals: {
    weather_aqi: { precip_mm: number; apparent_temp_c: number; us_aqi: number; data_source?: string };
    sports_schedule: {
      data_source: string;
      sports_intensity: number;
      active_matches: {
        match_name: string;
        league?: string;
        venue?: string;
        phase: string;
        effective_intensity: number;
      }[];
    };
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
    pos_market_basket: {
      top_rules_count: number;
      top_rules: MarketBasketRule[];
      data_source: string;
    };
    app_clickstream: {
      data_source: string;
      total_searches_15m: number;
      trending_queries: {
        query: string;
        sku_category: string;
        searches_15m: number;
        velocity_lift: number;
        add_to_cart_rate: number;
      }[];
      zero_result_queries: {
        query: string;
        sku_category: string;
        misses_15m: number;
        actionable_gap?: string;
      }[];
    };
    nearby_events_pois: {
      data_source: string;
      nearby_intensity: number;
      nearby_pois: {
        poi_name: string;
        poi_type: string;
        distance_km: number;
        crowd_index: number;
      }[];
    };
  };
  wms_inventory_skus?: {
    sku_id: string;
    sku_name: string;
    sku_category: string;
    sku_subgroup: string;
    variations: string[];
    available_qty: number;
    reserved_qty: number;
    days_of_cover: number;
    hours_to_expiry: number | null;
    margin_pct: number;
    stock_status: string;
    data_source: string;
  }[];
}

export interface DataSourceStatusRow {
  factor_id: string;
  name: string;
  active_mode: string;
  availability: string;
  kafka_topic: string;
  free_tier: string;
  connector_container?: string;
}

/* --- Stage 3/4: 7-Pillar Live Signal Impact, Stream Inspector & 11-Connector Fleet --- */

export type SignalSourceTag =
  | 'LIVE_WEB'
  | 'CALENDAR_GEO'
  | 'LIVE_DOCKER_ML'
  | 'LIVE_DOCKER_OPS'
  | 'CAUSAL_SYNTHETIC';

export interface PillarWaterfallItem {
  pillar_id: string;
  order: number;
  label: string;
  connector_name: string;
  kafka_topic: string;
  source_tag: SignalSourceTag;
  data_source: string;
  headline_summary: string;
  numeric_value: number;
  numeric_unit: string;
  winner_delta_pts: number;
  peak_signal_pts: number;
  decay_pct: number;
  age_minutes: number;
  half_life_minutes: number;
  is_veto: boolean;
  is_auto_discovered: boolean;
  event_count: number;
}

export interface StreamSignalEvent {
  event_id: string;
  schema_version: string;
  connector_name: string;
  kafka_topic: string;
  signal_pillar: string;
  pillar_label: string;
  event_key: string;
  city_id: string;
  pin_code: string;
  data_source: string;
  source_tag: SignalSourceTag;
  severity_score: number;
  numeric_value: number;
  numeric_unit: string;
  headline_summary: string;
  target_section: string;
  top_delta_pts: number;
  effective_deltas: Record<string, number>;
  decay_pct: number;
  age_minutes: number;
  half_life_minutes: number;
  event_ts_utc: string;
  ingested_at_utc: string;
  expires_at_utc: string;
  is_expired: boolean;
}

export interface SevenPillarRankedSection {
  sku_category: string;
  blended_score: number;
  raw_score: number;
  is_vetoed: boolean;
  pillar_points: Record<string, number>;
}

export interface ConclusionDiff {
  has_active_overrides: boolean;
  winner_changed: boolean;
  baseline_winner_section: string;
  current_winner_section: string;
  baseline_winner_score: number;
  current_winner_score: number;
  score_delta: number;
  baseline_demand_lift_pct: number;
  current_demand_lift_pct: number;
  demand_lift_delta_pct: number;
  baseline_budget_multiplier: number;
  current_budget_multiplier: number;
  budget_multiplier_delta: number;
  deciding_pillar: string;
  circuit_breaker_triggered: boolean;
}

export interface SimulationPreset {
  preset_id: string;
  label: string;
  pillar_id: string;
  connector_name: string;
  source_tag: SignalSourceTag;
  description: string;
}

export interface ConnectorRegistryEntry {
  connector_id: string;
  container_name: string;
  status_type: string;
  archetype: string;
  provider: string;
  kafka_topics: string[];
  cadence_sec: number;
  cadence_label: string;
  half_life_minutes: number;
  source_tag: SignalSourceTag;
  pillar_id: string;
  pillar_label: string;
  mem_limit: string;
}

export interface SevenPillarImpactResponse {
  schema_version: string;
  pin_code: string;
  city_id: string;
  zone_name: string;
  cohort: Cohort;
  evaluated_at_utc: string;
  pipeline_mode: 'docker_clickhouse_live' | 'live_web_collectors_direct' | string;
  winner_section: string;
  winner_score: number;
  runner_up_section: string | null;
  runner_up_score: number;
  demand_lift_pct: number;
  budget_multiplier: number;
  deciding_pillar: string;
  circuit_breaker_triggered: boolean;
  vetoed_sections: string[];
  active_overrides: string[];
  pillar_waterfall: PillarWaterfallItem[];
  ranked_sections: SevenPillarRankedSection[];
  stream_events: StreamSignalEvent[];
  connector_count: number;
  feed_refresh_meta?: {
    refreshed_at_utc: string;
    total_envelopes: number;
    source_tag_counts: Record<string, number>;
    pillar_counts: Record<string, number>;
  };
  conclusion_diff: ConclusionDiff;
  available_presets: SimulationPreset[];
  connector_registry: ConnectorRegistryEntry[];
}

export interface RefreshLiveSignalsResponse {
  status: string;
  refreshed_at_utc: string;
  total_envelopes: number;
  source_tag_counts: Record<string, number>;
  pillar_counts: Record<string, number>;
  seven_pillar?: SevenPillarImpactResponse;
}

export interface SimulateSignalResponse {
  status: string;
  pin_code: string;
  preset_id?: string;
  override_label?: string;
  seven_pillar: SevenPillarImpactResponse;
}

