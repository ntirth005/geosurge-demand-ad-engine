import test from 'node:test';
import assert from 'node:assert/strict';
import {
  buildCampaignBriefV2,
  buildCustomerNotificationPreviews,
  buildPinUnderTheHoodSteps,
  buildSellerOpsAlerts,
  computePortfolioRollup,
  computeRecommendedMultiplier,
  computeSellerSalesImpact,
  computeSpikeScore,
  humanizeCode,
  rainMultiplier,
  toCsv,
  validateHysteresisThresholds,
  welchTTest,
} from './geosurgeLogic.ts';
import { GeoSurgeEngine } from '../../server/geosurgeEngine.ts';
import type { PinAssortmentResponse, PinHeatmapRow } from './types.ts';

test('causal rain multiplier and spike scoring match shared/causal_demand.py math', () => {
  assert.equal(rainMultiplier(0, false), 1.0);
  const stormMeal = rainMultiplier(15.5, true);
  assert.ok(stormMeal > 1.55 && stormMeal < 1.65, `expected ~1.57, got ${stormMeal}`);

  const { exogenousLiftPct, spikeScore } = computeSpikeScore(240, 160);
  assert.equal(exogenousLiftPct, 50);
  assert.equal(spikeScore, 90.91);
  assert.equal(computeRecommendedMultiplier(90.91), 2.23);
  assert.equal(computeRecommendedMultiplier(45), 1.0);
});

test('hysteresis threshold validator enforces >= 10 point deadband', () => {
  assert.equal(validateHysteresisThresholds(75, 60), null);
  assert.equal(validateHysteresisThresholds(75, 65), null);
  assert.ok(validateHysteresisThresholds(75, 66)?.includes('<= Trigger Threshold - 10'));
  assert.ok(validateHysteresisThresholds(30, 15)?.includes('between 40 and 99'));
});

test('Welch t-test identifies statistically significant Treatment vs Control lift', () => {
  const treatment = [1.48, 1.52, 1.44, 1.56, 1.49];
  const control = [1.02, 0.99, 1.04, 1.01, 0.98];
  const res = welchTTest(treatment, control);
  assert.ok(res.tStat !== null && res.tStat > 15);
  assert.ok(res.pValue !== null && res.pValue < 0.001);
  assert.equal(res.isSignificant, true);

  const insufficient = welchTTest([1.2], [1.0]);
  assert.equal(insufficient.isSignificant, false);
  assert.equal(insufficient.pValue, null);
});

test('pin under-the-hood explainer strictly reports Guardrail #8 for Control pins', () => {
  const controlPin: PinHeatmapRow = {
    pin_code: '400051',
    city_id: 'BOM',
    zone_name: 'Bandra East',
    lat: 19.0607,
    lon: 72.852,
    cohort: 'CONTROL',
    forecast_hour_utc: '2026-12-05T14:00:00Z',
    predicted_orders: 280,
    counterfactual_baseline_orders: 185,
    exogenous_lift_pct: 51.35,
    spike_score: 93.36,
    recommended_multiplier: 2.3,
    primary_driver: 'Heavy Rainfall (14.5 mm/hr)',
    primary_driver_category: 'RAIN',
    scoring_mode: 'LGBM',
    model_version: 'lgbm_v1',
    temp_c: 29,
    precip_mm: 14.5,
    us_aqi: 78,
    event_intensity: 0.2,
    current_state: 'IDLE',
    active_multiplier: 1.0,
    active_sku_theme: null,
    top_drivers: [],
    hot_orders_15m: 62,
    live_capacity_utilization_pct: 58,
    live_rider_eta_min: 18,
    is_store_unserviceable: false,
  };

  const trace = buildPinUnderTheHoodSteps(controlPin);
  assert.ok(trace.guardrailReasons[0].includes('Guardrail #8'));
  assert.ok(trace.decisionSummary.includes('CONTROL'));
});

test('CSV and v2 campaign brief exporters produce valid outputs', () => {
  const csv = toCsv([
    { pin_code: '400050', note: 'Bandra, West', budget: 2500 },
  ]);
  assert.equal(csv, 'pin_code,note,budget\n400050,"Bandra, West",2500');
  assert.equal(humanizeCode('PHARMA_OTC_WELLNESS'), 'Pharma OTC Wellness');

  const brief = buildCampaignBriefV2({
    pin_code: '400050',
    city_id: 'BOM',
    zone_name: 'Bandra West',
    cohort: 'TREATMENT',
    evaluated_at_utc: '2026-12-05T10:00:00Z',
    recommended_primary_range: 'HOT_FOOD_BEVERAGE',
    recommended_primary_subgroup: 'CHAI_COFFEE_PREMIX',
    recommended_marketing_action: 'AGGRESSIVE_BOOST',
    recommendations: [],
    signals: {} as PinAssortmentResponse['signals'],
  });
  assert.equal(brief.schema_version, 'geosurge.strategic_campaign_brief.v2');
  assert.equal(brief.pin_code, '400050');
});

test('computePortfolioRollup aggregates launch-ready, control, blocked, and pacing cleanly', () => {
  const items: PinAssortmentResponse[] = [
    {
      pin_code: '400050',
      city_id: 'BOM',
      zone_name: 'Bandra West',
      cohort: 'TREATMENT',
      evaluated_at_utc: '2026-12-05T10:00:00Z',
      recommended_primary_range: 'HOT_FOOD_BEVERAGE',
      recommended_primary_subgroup: 'CHAI_COFFEE_PREMIX',
      recommended_marketing_action: 'AGGRESSIVE_BOOST',
      strategic_verdict: 'LAUNCH_NOW',
      real_signal_score: 78.4,
      expected_demand_lift_pct: 38.0,
      recommended_budget_multiplier: 1.5,
      stock_buffer_pct: 30,
      daily_budget_inr: 6500,
      expected_net_profit_inr: 28000,
      recommendations: [],
      signals: {} as PinAssortmentResponse['signals'],
    },
    {
      pin_code: '400053',
      city_id: 'BOM',
      zone_name: 'Andheri West',
      cohort: 'CONTROL',
      evaluated_at_utc: '2026-12-05T10:00:00Z',
      recommended_primary_range: 'HOT_FOOD_BEVERAGE',
      recommended_primary_subgroup: 'CHAI_COFFEE_PREMIX',
      recommended_marketing_action: 'HOLD_CONTROL',
      strategic_verdict: 'HOLD_CONTROL_COHORT',
      real_signal_score: 76.2,
      expected_demand_lift_pct: 36.5,
      recommended_budget_multiplier: 1.0,
      daily_budget_inr: 0,
      expected_net_profit_inr: 0,
      recommendations: [],
      signals: {} as PinAssortmentResponse['signals'],
    },
    {
      pin_code: '122002',
      city_id: 'DEL',
      zone_name: 'DLF Cyber City',
      cohort: 'TREATMENT',
      evaluated_at_utc: '2026-12-05T10:00:00Z',
      recommended_primary_range: 'SUMMER_HYDRATION',
      recommended_primary_subgroup: 'ELECTROLYTES',
      recommended_marketing_action: 'PAUSE_STOCKOUT',
      strategic_verdict: 'RESTOCK_FIRST',
      daily_budget_inr: 0,
      expected_net_profit_inr: 0,
      recommendations: [],
      signals: {} as PinAssortmentResponse['signals'],
    },
  ];

  const rollup = computePortfolioRollup(items, [], 2, new Set(['400050']), 1_000_000);
  assert.equal(rollup.totalPins, 3);
  assert.equal(rollup.launchReadyPins, 1);
  assert.equal(rollup.liveLaunchedPins, 1);
  assert.equal(rollup.controlHoldoutPins, 1);
  assert.equal(rollup.blockedPins, 1);
  assert.equal(rollup.pendingApprovalsCount, 2);
  assert.equal(rollup.avgRealSignalScore, 78.4);
  assert.equal(rollup.avgDemandLiftPct, 38.0);
  assert.equal(rollup.avgBudgetMultiplier, 1.5);
  assert.equal(rollup.topSurgingSection, 'HOT_FOOD_BEVERAGE');
  assert.equal(rollup.topSurgingSectionCount, 1);
  assert.equal(rollup.totalDailyBudgetInr, 6500);
  assert.equal(rollup.totalExpectedProfitInr, 28000);
  assert.equal(rollup.topOpportunities[0].pin_code, '400050');
  assert.equal(rollup.topOpportunities[0].is_live, true);
});

test('buildCustomerNotificationPreviews renders all 4 channels and switches Variant A vs B headlines', () => {
  const detail = {
    pin_code: '400050',
    city_id: 'BOM',
    zone_name: 'Bandra West',
    cohort: 'TREATMENT',
    evaluated_at_utc: '2026-12-05T10:00:00Z',
    recommended_primary_range: 'HOT_FOOD_BEVERAGE',
    recommended_primary_subgroup: 'CHAI_COFFEE_PREMIX',
    recommended_marketing_action: 'AGGRESSIVE_BOOST',
    recommendations: [],
    signals: {
      weather_aqi: { precip_mm: 12.4, apparent_temp_c: 29, us_aqi: 74 },
      road_traffic: { estimated_rider_delay_min: 5 },
      app_clickstream: { trending_queries: [{ query: 'masala chai 10 min', volume: 180 }] },
    },
    strategic_plan: {
      ad_brief: {
        primary_category: 'HOT_FOOD_BEVERAGE',
        headline: 'Rainy-Day Masala Chai in 15 Mins',
        variant_b_headline: 'Skip the Downpour — Steaming Chai Combo at Your Door',
        target_audience: 'Rain-Day Repeat Buyers',
        eligible_push_reach: 12000,
        eligible_whatsapp_reach: 4500,
        delivery_eta_min: 17,
        bundle_offer: {
          title: 'Monsoon Chai + Samosa Combo',
          offer_price_inr: 299,
          mrp_inr: 349,
          savings_inr: 50,
        },
      },
    },
  } as unknown as PinAssortmentResponse;

  const previewsA = buildCustomerNotificationPreviews(detail, 'A');
  const previewsB = buildCustomerNotificationPreviews(detail, 'B');
  assert.equal(previewsA.length, 4);
  assert.deepEqual(
    previewsA.map((p) => p.channelId),
    ['app_push', 'whatsapp', 'meta', 'google']
  );
  assert.ok(previewsA[2].title.includes('Rainy-Day Masala Chai'));
  assert.ok(previewsB[2].title.includes('Skip the Downpour'));
  assert.equal(previewsA[3].searchQuery, 'masala chai 10 min');
});

test('GeoSurgeEngine calibrates realistic iROAS, builds 7d forecast ledger, and enforces Control lock on launch', () => {
  const engine = new GeoSurgeEngine();
  const inc = engine.getIncrementality('ALL', 7);
  assert.ok(inc.iroas >= 6.5 && inc.iroas <= 11.5, `expected realistic iROAS 6.5x-11.5x, got ${inc.iroas}x`);
  assert.equal(inc.forecast_vs_actual?.length, 7);
  assert.ok((inc.forecast_vs_actual?.[0].accuracy_pct ?? 0) >= 82);

  // Treatment launch succeeds and dispatches webhooks
  const launched = engine.launchPinCampaign({
    pin_code: '400050',
    campaign_name: 'Bandra Rain Chai Boost',
    primary_category: 'HOT_FOOD_BEVERAGE',
    offer_title: 'Monsoon Chai Combo',
    creative_variant: 'B',
    headline: 'Steaming Chai in 15 Mins',
    daily_budget_inr: 6500,
    expected_net_profit_inr: 28000,
    channels: ['App Push', 'WhatsApp VIP', 'Meta Feed', 'Google Search'],
    reach_users: 14000,
    action: 'LAUNCH',
  });
  assert.equal(launched.status, 'LIVE');
  assert.equal(engine.listLaunchedCampaigns().length, 1);

  // Control pin launch throws 409
  const controlPin = engine.getGeoHeatmap('ALL', 0).pins.find((p) => p.cohort === 'CONTROL');
  assert.ok(controlPin, 'expected at least one CONTROL pin');
  assert.throws(
    () =>
      engine.launchPinCampaign({
        pin_code: controlPin.pin_code,
        campaign_name: 'Blocked Control Campaign',
        primary_category: 'HOT_FOOD_BEVERAGE',
        offer_title: 'Combo',
        creative_variant: 'A',
        headline: 'Test',
        daily_budget_inr: 5000,
        expected_net_profit_inr: 15000,
        channels: ['App Push'],
        reach_users: 5000,
      }),
    /Control Holdout Lock/
  );
});

test('buildSellerOpsAlerts produces real-signal Growth, Store Buffer, and Owner Digest alerts with zero fake rupees', () => {
  const detail = {
    pin_code: '400050',
    city_id: 'BOM',
    zone_name: 'Bandra West',
    cohort: 'TREATMENT',
    evaluated_at_utc: '2026-12-05T10:00:00Z',
    recommended_primary_range: 'RAINWEAR_UMBRELLA',
    recommended_primary_subgroup: 'UMBRELLAS',
    recommended_marketing_action: 'AGGRESSIVE_BOOST',
    real_signal_score: 82.5,
    expected_demand_lift_pct: 40.6,
    recommended_budget_multiplier: 1.55,
    stock_buffer_pct: 35,
    recommendations: [],
    signals: {
      weather_aqi: { precip_mm: 14.5, apparent_temp_c: 29, us_aqi: 78 },
      road_traffic: { estimated_rider_delay_min: 10 },
    },
    strategic_plan: {
      ad_brief: {
        cohort: 'TREATMENT',
        verdict: 'LAUNCH_NOW',
        primary_category: 'RAINWEAR_UMBRELLA',
        composite_score: 82.5,
        real_signal_score: 82.5,
        expected_demand_lift_pct: 40.6,
        recommended_budget_multiplier: 1.55,
        budget_shift_pct: 24,
        stock_buffer_pct: 35,
        flight_window_hours: 6,
        signal_provenance: ['Open-Meteo Weather & AQI', '2026 Events & Holidays Calendar'],
        channel_mix: [
          { channel: 'Meta Feed & Reels', share_pct: 45, tactic: 'Geo-fenced boost', budget_inr: 0 },
          { channel: 'Google Local Search', share_pct: 55, tactic: 'High-intent search', budget_inr: 0 },
        ],
        reallocation_pct_sources: [
          { sku_category: 'BABY_PET_CARE', real_signal_score: 14.5, shift_pct: 12, action: 'TRIM_SHARE', reason: 'Low real-signal urgency' },
        ],
      },
      horizons: {
        week_1: {
          items: [
            {
              title: 'Weekend Payday Surge',
              days_away: 3,
              lead_category: 'SNACKS_PARTY',
              budget_multiplier: 1.4,
              start_date_ist: '2026-12-08',
            },
          ],
        },
        month_1: { items: [] },
      },
    },
  } as unknown as PinAssortmentResponse;

  const rollup = computePortfolioRollup([detail], [], 2, new Set(), 2_400_000);
  const opsRow = { live_capacity_utilization_pct: 82, live_rider_eta_min: 26, is_store_unserviceable: false } as PinHeatmapRow;

  const alerts = buildSellerOpsAlerts(detail, rollup, opsRow);
  assert.equal(alerts.length, 3);
  assert.deepEqual(
    alerts.map((a) => a.alertId),
    ['growth_slack', 'ops_whatsapp', 'owner_digest']
  );
  assert.ok(alerts[0].subject.includes('Bandra West'));
  assert.ok(alerts[0].subject.includes('1.55x'));
  assert.ok(!alerts[0].subject.includes('₹'));
  assert.ok(!alerts[0].summary.includes('₹'));
  assert.equal(alerts[1].upcomingCatalysts?.[0].title, 'Weekend Payday Surge');
  assert.equal(alerts[1].upcomingCatalysts?.[0].bufferPct, 30);
  assert.ok(alerts[2].subject.includes('GeoSurge Morning Brief'));
  assert.equal(alerts[2].topZones?.[0].liftPct, 40.6);

  // Control pin locks Growth Alert to holdout while keeping Ops stock buffer alert active
  const controlDetail = {
    ...detail,
    cohort: 'CONTROL',
    strategic_plan: {
      ...detail.strategic_plan,
      ad_brief: { ...detail.strategic_plan!.ad_brief, cohort: 'CONTROL', verdict: 'HOLD_CONTROL_COHORT' },
    },
  } as unknown as PinAssortmentResponse;
  const controlAlerts = buildSellerOpsAlerts(controlDetail, rollup, opsRow);
  assert.equal(controlAlerts[0].severity, 'locked');
  assert.ok(controlAlerts[0].subject.includes('HOLDOUT LOCKED'));
  assert.equal(controlAlerts[1].upcomingCatalysts?.[0].title, 'Weekend Payday Surge');
});

test('computeSellerSalesImpact projects exact sales, net profit, iROAS, and break-even lift from user store numbers', () => {
  const res = computeSellerSalesImpact({
    dailySectionOrders: 100,
    avgOrderValueInr: 500,
    grossMarginPct: 30,
    fulfillmentCostPerOrderInr: 40,
    dailyAdBudgetInr: 4000,
    demandLiftPct: 40,
    budgetMultiplier: 1.5,
  });

  // 100 base orders + 40% lift = 140 surge orders (+40 extra)
  assert.equal(res.baselineDailyOrders, 100);
  assert.equal(res.incrementalOrders, 40);
  assert.equal(res.surgeDailyOrders, 140);
  assert.equal(res.baselineRevenueInr, 50000);
  assert.equal(res.incrementalRevenueInr, 20000);
  assert.equal(res.surgeRevenueInr, 70000);
  // 4000 * 1.5 = 6000 recommended spend (+2000 extra)
  assert.equal(res.recommendedAdSpendInr, 6000);
  assert.equal(res.incrementalAdSpendInr, 2000);
  // Net margin/order = 500*0.30 - 40 = 110; gross profit on 40 extra = 4400; net profit = 4400 - 2000 = 2400
  assert.equal(res.netMarginPerOrderInr, 110);
  assert.equal(res.incrementalGrossProfitInr, 4400);
  assert.equal(res.estimatedIncrementalNetProfitInr, 2400);
  // iROAS = 20000 / 2000 = 10.0x
  assert.equal(res.estimatedIncrementalRoas, 10);
  // Break-even orders = 2000 / 110 = 18.18 -> 18.2% lift
  assert.equal(res.breakEvenLiftPct, 18.2);
});


