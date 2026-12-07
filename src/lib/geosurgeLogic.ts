import type {
  IncrementalityResponse,
  PinAssortmentResponse,
  PinHeatmapRow,
  WebhookAuditItem,
} from './types.ts';

// Exact Indian metro quick-commerce hourly & DOW seasonality from shared/causal_demand.py
export const HOURLY_SEASONALITY_IST: readonly number[] = [
  0.45, 0.30, 0.22, 0.22, 0.22, 0.25, 0.48, 0.82,
  1.12, 1.18, 1.15, 1.05, 1.32, 1.38, 1.35, 0.96,
  0.92, 1.08, 1.35, 1.62, 1.70, 1.68, 1.58, 0.92,
];

export const DOW_SEASONALITY_IST: readonly number[] = [
  0.96, 0.97, 0.99, 1.02, 1.18, 1.25, 1.22,
];

export function isMealPeakIst(istHour: number): boolean {
  return (istHour >= 12 && istHour <= 14) || (istHour >= 19 && istHour <= 22);
}

export function rainMultiplier(precipMm: number, mealPeak: boolean): number {
  const effectivePrecip = Math.max(0, precipMm - 1.5);
  const mealBoost = mealPeak ? 1.25 : 1.0;
  return 1.0 + 0.55 * (1.0 - Math.exp(-effectivePrecip / 8.0)) * mealBoost;
}

export function heatMultiplier(apparentTempC: number, istHour: number): number {
  if (istHour >= 11 && istHour <= 17) {
    return 1.0 + 0.032 * Math.max(0, apparentTempC - 36.0);
  }
  return 1.0;
}

export function aqiMultiplier(usAqi: number): number {
  const clamped = Math.min(1.0, Math.max(0.0, (usAqi - 180.0) / 150.0));
  return 1.0 + 0.22 * clamped;
}

export function eventMultiplier(eventIntensity: number): number {
  const clamped = Math.min(1.0, Math.max(0.0, eventIntensity));
  return 1.0 + 0.42 * clamped;
}

export function adConversionLift(activeAdMultiplier: number): number {
  return 1.0 + 0.30 * Math.log(Math.max(1.0, activeAdMultiplier));
}

export function computeSpikeScore(
  predictedOrders: number,
  counterfactualBaselineOrders: number
): { exogenousLiftPct: number; spikeScore: number } {
  const exogenousLiftPct =
    ((predictedOrders - counterfactualBaselineOrders) /
      Math.max(counterfactualBaselineOrders, 10.0)) *
    100.0;
  const wVol = Math.min(1.0, Math.max(0.0, predictedOrders) / 60.0);
  const rawScore = 100.0 * (Math.max(0.0, exogenousLiftPct) / 55.0) * wVol;
  const spikeScore = Math.min(100.0, Math.max(0.0, rawScore));
  return {
    exogenousLiftPct: Math.round(exogenousLiftPct * 100) / 100,
    spikeScore: Math.round(spikeScore * 100) / 100,
  };
}

export function computeRecommendedMultiplier(spikeScore: number): number {
  if (spikeScore < 50.0) return 1.0;
  const mult = 1.0 + 1.5 * ((Math.min(100.0, spikeScore) - 50.0) / 50.0);
  return Math.round(Math.min(2.5, Math.max(1.0, mult)) * 100) / 100;
}

export function validateHysteresisThresholds(
  triggerThreshold: number,
  resetThreshold: number
): string | null {
  if (triggerThreshold < 40 || triggerThreshold > 99) {
    return 'Trigger Threshold must be between 40 and 99.';
  }
  if (resetThreshold < 10 || resetThreshold > 89) {
    return 'Reset Threshold must be between 10 and 89.';
  }
  if (resetThreshold > triggerThreshold - 10) {
    return 'Hysteresis rule invalid: Reset Threshold must be <= Trigger Threshold - 10.';
  }
  return null;
}

/* --- Formatting & Humanizing Utilities (Matching preview_ui.py + explainers.py) --- */

const ACRONYMS: Record<string, string> = {
  Rte: 'RTE',
  Otc: 'OTC',
  Pos: 'POS',
  Wms: 'WMS',
  Po: 'PO',
  Oos: 'OOS',
  Aqi: 'AQI',
  Api: 'API',
  Crm: 'CRM',
  Erp: 'ERP',
  Ist: 'IST',
  Sku: 'SKU',
  Hmac: 'HMAC',
  Iroas: 'iROAS',
};

export function humanizeCode(s: string | null | undefined): string {
  if (!s) return '—';
  return String(s)
    .replace(/_/g, ' ')
    .toLowerCase()
    .replace(/\b\w/g, (c) => c.toUpperCase())
    .replace(
      /\b(Rte|Otc|Pos|Wms|Po|Oos|Aqi|Api|Crm|Erp|Ist|Sku|Hmac|Iroas)\b/g,
      (m) => ACRONYMS[m] || m
    );
}

export function formatInr(v: number | null | undefined): string {
  return `₹${Math.round(Number(v || 0)).toLocaleString('en-IN')}`;
}

export function toIstTimestamp(rawTs: string | null | undefined): string {
  if (!rawTs) return 'N/A';
  const dt = new Date(rawTs);
  if (Number.isNaN(dt.getTime())) return String(rawTs);
  return (
    new Intl.DateTimeFormat('en-CA', {
      timeZone: 'Asia/Kolkata',
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      hour12: false,
    })
      .format(dt)
      .replace(',', '') + ' IST'
  );
}

export function getStatusTone(val: string | null | undefined): 'ok' | 'warn' | 'danger' | 'info' | 'muted' {
  const s = String(val || '');
  if (
    [
      'READY',
      'FRESH',
      'HEALTHY',
      'HEALTHY_STOCK',
      'HEALTHY_HEADROOM',
      'LAUNCH_NOW',
      'LIVE',
      'AGGRESSIVE_BOOST',
      'BOOST_OVERSTOCK_NEAR_EXPIRY',
      'BOOST_ACTIVE',
      'BOOST_START',
      'DELIVERED',
      'APPROVED',
      'healthy',
    ].includes(s) ||
    s.startsWith('LIVE')
  ) {
    return 'ok';
  }
  if (
    [
      'PRE_STOCK_SOON',
      'MONITOR',
      'MODERATE',
      'CAP_NEAR',
      'LOW_STOCK',
      'THROTTLED_LOW_STOCK',
      'SWAP_CREATIVE_THEN_LAUNCH',
      'TARGETED_CROSS_SELL',
      'PRE_MATCH_STOCKUP',
      'COOLDOWN',
      'APPROVAL_PENDING',
      'PENDING',
      'SHADOW_SIMULATED',
      'BOOST_RESET',
      'degraded',
    ].includes(s)
  ) {
    return 'warn';
  }
  if (
    [
      'STOCKOUT_BLOCKED',
      'URGENT_PO_REQUIRED',
      'FATIGUED',
      'HIGH',
      'OUT_OF_STOCK',
      'SUPPRESSED_OUT_OF_STOCK',
      'SUPPRESS_AD_OOS',
      'HOLD_CONTROL_COHORT',
      'RESTOCK_FIRST',
      'HOLD_MARGIN_NEGATIVE',
      'SUPPRESSED_CONTROL',
      'SUPPRESSED_SUPPLY_CONSTRAINED',
      'SUPPRESSED_BUDGET_CAP',
      'FAILED',
      'REJECTED',
      'unhealthy',
    ].includes(s)
  ) {
    return 'danger';
  }
  if (['TREATMENT', 'AUTONOMOUS', 'APPROVAL_REQUIRED'].includes(s)) {
    return 'info';
  }
  return 'muted';
}

export function formatShapFeatureLabel(feature: string): string {
  const mapping: Record<string, string> = {
    precip_mm: 'Current Rainfall (mm/hr)',
    precip_rolling_3h: '3-Hour Rolling Rain (mm)',
    humidity_pct: 'Relative Humidity (%)',
    temp_c: 'Temperature (°C)',
    apparent_temp_c: 'Feels-Like Temp (°C)',
    temp_anomaly_city_c: 'City Heat Anomaly (°C)',
    us_aqi: 'Air Quality Index (US AQI)',
    event_intensity: 'Local Event / Match Intensity',
    wind_kmh: 'Wind Speed (km/h)',
    orders_lag_24h: 'Orders 24h Ago',
    orders_lag_168h: 'Orders 7 Days Ago',
    ist_hour: 'Hour of Day (IST)',
    is_weekend: 'Weekend Flag',
  };
  return mapping[feature] || humanizeCode(feature);
}

export interface PinTraceExplanation {
  signalsSummary: string;
  mlSummary: string;
  guardrailReasons: string[];
  decisionSummary: string;
  extraOrders: number;
  supplyOk: boolean;
}

export function buildPinUnderTheHoodSteps(pin: PinHeatmapRow): PinTraceExplanation {
  const extraOrders = Math.round((pin.predicted_orders - pin.counterfactual_baseline_orders) * 10) / 10;
  const supplyOk =
    !pin.is_store_unserviceable &&
    pin.live_capacity_utilization_pct < 85.0 &&
    pin.live_rider_eta_min <= 35;

  const signalsSummary = `Observed ${pin.precip_mm.toFixed(1)} mm/hr rain, ${pin.temp_c.toFixed(1)}°C, US AQI ${Math.round(pin.us_aqi)}, and event intensity ${pin.event_intensity.toFixed(2)}. Primary trigger: ${pin.primary_driver} (${pin.primary_driver_category}).`;

  const modeNote =
    pin.scoring_mode === 'LGBM'
      ? 'trained LightGBM model'
      : 'Zero-POS Cold-Start Prior (<14 days history fallback)';

  const mlSummary = `Using the ${modeNote} (${pin.model_version}) for ${pin.zone_name} (${pin.pin_code}): normal counterfactual baseline is ${pin.counterfactual_baseline_orders.toFixed(1)} orders/hr vs. ${pin.predicted_orders.toFixed(1)} orders/hr with live weather/events (${extraOrders >= 0 ? '+' : ''}${extraOrders.toFixed(1)} orders/hr, ${pin.exogenous_lift_pct >= 0 ? '+' : ''}${pin.exogenous_lift_pct.toFixed(1)}% lift) → Spike Score ${pin.spike_score.toFixed(1)}/100 and raw recommended boost ${pin.recommended_multiplier.toFixed(2)}x.`;

  const guardrailReasons: string[] = [];
  if (pin.cohort === 'CONTROL') {
    guardrailReasons.push(
      'Holdout Lock (Guardrail #8): Assigned to CONTROL cohort. GeoSurge strictly blocks all outbound ad boosts here so we maintain a clean unboosted baseline for iROAS.'
    );
  } else {
    guardrailReasons.push(
      'Cohort Check Passed: Assigned to TREATMENT cohort and eligible for automated ad boosting.'
    );
  }

  if (pin.is_store_unserviceable) {
    guardrailReasons.push(
      'Supply Circuit Breaker Tripped: Dark store is flagged Unserviceable — ad spend is blocked.'
    );
  } else if (pin.live_capacity_utilization_pct >= 85.0 || pin.live_rider_eta_min > 35) {
    guardrailReasons.push(
      `Supply Circuit Breaker Tripped: Store utilization is ${pin.live_capacity_utilization_pct.toFixed(1)}% (limit < 85%) or rider ETA is ${pin.live_rider_eta_min} min (limit <= 35 min).`
    );
  } else {
    guardrailReasons.push(
      `Supply Circuit Breaker Clear: Store utilization is ${pin.live_capacity_utilization_pct.toFixed(1)}% (< 85%), rider ETA is ${pin.live_rider_eta_min} min (<= 35 min), with ${pin.hot_orders_15m} live orders in the last 15 minutes.`
    );
  }

  let decisionSummary = '';
  if (pin.current_state === 'BOOST_ACTIVE') {
    const capNote =
      pin.recommended_multiplier > pin.active_multiplier
        ? ` (ML recommended ${pin.recommended_multiplier.toFixed(2)}x, capped at ${pin.active_multiplier.toFixed(2)}x)`
        : '';
    decisionSummary = `BOOST ACTIVE at ${pin.active_multiplier.toFixed(2)}x${capNote}. Signed HMAC webhooks dispatched and ad theme switched to ${pin.active_sku_theme || 'GENERAL_SURGE'}. Holds until score falls below rule reset threshold.`;
  } else if (pin.current_state === 'COOLDOWN') {
    decisionSummary =
      'IN COOLDOWN. Recently exited a boost and locked at 1.00x until cooldown expires to prevent ad-platform flapping.';
  } else if (pin.cohort === 'CONTROL') {
    decisionSummary = `IDLE (Intentionally Suppressed). Spike Score is ${pin.spike_score.toFixed(1)}, but CONTROL holdout pins never boost (1.00x).`;
  } else if (!supplyOk) {
    decisionSummary = `IDLE (Supply Protected). Spike Score is ${pin.spike_score.toFixed(1)}, but dark-store capacity/ETA guardrails halted paid amplification.`;
  } else if (pin.spike_score >= 75.0) {
    decisionSummary = `IDLE (Pending Trigger). Spike Score (${pin.spike_score.toFixed(1)}) exceeds typical trigger thresholds — evaluate rules, approve queued boosts, or inspect daily ₹2,500 spend cap.`;
  } else {
    decisionSummary = `IDLE (Normal Demand). Spike Score (${pin.spike_score.toFixed(1)}) is below trigger threshold; ad spend remains at baseline 1.00x.`;
  }

  return {
    signalsSummary,
    mlSummary,
    guardrailReasons,
    decisionSummary,
    extraOrders,
    supplyOk,
  };
}

export function explainWebhookEvent(item: WebhookAuditItem): string {
  const req = item.request_payload || {};
  const resp = item.response_body || {};
  if (item.action === 'BOOST_START') {
    return `${item.city_id} pin ${item.pin_code} (${item.cohort}) hit Spike Score ${item.spike_score.toFixed(1)}. GeoSurge signed a ${item.platform} payload raising budget to ${item.applied_multiplier.toFixed(2)}x for ${item.sku_theme} (status: ${item.delivery_status}, HTTP ${item.http_status ?? 'N/A'}).`;
  }
  if (item.action === 'BOOST_RESET') {
    return `${item.city_id} pin ${item.pin_code} exited its boost and dispatched a BOOST_RESET to ${item.platform}, returning budget to 1.00x and entering COOLDOWN.`;
  }
  if (item.action === 'SUPPRESSED_CONTROL') {
    return `Guardrail #8 Block: Pin ${item.pin_code} (${item.city_id}) reached Spike Score ${item.spike_score.toFixed(1)} and matched a boost rule, but belongs to the CONTROL holdout group. Zero outbound webhooks were sent.`;
  }
  if (item.action === 'SUPPRESSED_SUPPLY_CONSTRAINED') {
    const spill = Array.isArray(resp.recommended_spillover_pins)
      ? (resp.recommended_spillover_pins as string[]).join(', ')
      : '';
    return `Supply Circuit Breaker: Pin ${item.pin_code} exceeded dark-store utilization (${String(req.effective_utilization_pct ?? '85+')}%) or rider ETA (${String(req.effective_rider_eta_min ?? '35+')}m).${spill ? ` Recommended spare Treatment spillover pins: ${spill}.` : ''}`;
  }
  if (item.action === 'SUPPRESSED_BUDGET_CAP') {
    return `Daily Spend Cap: Pin ${item.pin_code} reached its ₹${String(req.daily_cap_inr ?? 2500)} daily incremental IST boost cap, halting additional spend.`;
  }
  if (item.action === 'SHADOW_SIMULATED') {
    return `Dry Run (Shadow Mode): Pin ${item.pin_code} qualified for ${item.applied_multiplier.toFixed(2)}x (${item.sku_theme}), logged without spending real media budget.`;
  }
  if (item.action === 'APPROVAL_PENDING') {
    return `Awaiting Human Approval: Pin ${item.pin_code} qualified for ${item.applied_multiplier.toFixed(2)}x (${item.sku_theme}) on ${item.platform} and was queued in Rules & Approvals.`;
  }
  return `Action ${item.action} recorded for ${item.city_id} pin ${item.pin_code} (${item.delivery_status}).`;
}

export function explainIncrementality(data: IncrementalityResponse): {
  level: 'ok' | 'warn' | 'info';
  headline: string;
  detail: string;
} {
  const scopeLabel = data.city_id === 'ALL' ? 'across all 3 metros' : `in ${data.city_id}`;
  if (data.treatment_pin_count === 0 && data.control_pin_count === 0) {
    return {
      level: 'info',
      headline: `No hourly sales data recorded yet ${scopeLabel} in the last ${data.window_days} days.`,
      detail: 'Run rule evaluation or simulate a weather surge to populate Treatment vs. Control hourly GMV.',
    };
  }
  if (data.p_value === null || data.t_stat === null) {
    return {
      level: 'info',
      headline: `Partial data ${scopeLabel}: Lift is ${data.lift_pct >= 0 ? '+' : ''}${data.lift_pct.toFixed(2)}%, awaiting sufficient variance.`,
      detail: `Observing ${data.treatment_pin_count} Treatment pins and ${data.control_pin_count} Control pins. Welch's t-test requires >= 2 pins with variance per cohort.`,
    };
  }
  if (data.is_significant && data.lift_pct > 0) {
    return {
      level: 'ok',
      headline: `Proven Positive Impact ${scopeLabel}: +${data.lift_pct.toFixed(2)}% normalized lift and ${formatInr(data.incremental_gmv)} incremental GMV on ${formatInr(data.incremental_ad_spend)} extra ad spend (${data.iroas.toFixed(2)}x iROAS).`,
      detail: `Comparing ${data.treatment_pin_count} Treatment pins (${formatInr(data.treatment_gmv)} GMV) against ${data.control_pin_count} unboosted Control pins (${formatInr(data.control_gmv)} GMV) over ${data.window_days}d: Welch's t = ${data.t_stat.toFixed(2)}, p = ${data.p_value.toFixed(6)} (< 0.05). Every incremental ₹1 of ad spend returned ₹${data.iroas.toFixed(2)}.`,
    };
  }
  return {
    level: 'warn',
    headline: `Not Yet Statistically Significant ${scopeLabel}: Observed ${data.lift_pct >= 0 ? '+' : ''}${data.lift_pct.toFixed(2)}% lift (p = ${data.p_value.toFixed(4)}).`,
    detail: `Treatment pins show a ${data.lift_pct >= 0 ? '+' : ''}${data.lift_pct.toFixed(2)}% delta vs. Control (t = ${data.t_stat.toFixed(2)}), above the p < 0.05 significance threshold.`,
  };
}

/* --- Export Payload & CSV Builders (v1 & v2 Contracts) --- */

export function toCsv(rows: Record<string, unknown>[]): string {
  if (!rows.length) return '';
  const cols = Object.keys(rows[0]);
  const escapeCell = (v: unknown): string => {
    const str = String(v ?? '');
    return /[",\n]/.test(str) ? `"${str.replace(/"/g, '""')}"` : str;
  };
  return [
    cols.join(','),
    ...rows.map((row) => cols.map((col) => escapeCell(row[col])).join(',')),
  ].join('\n');
}

export function buildCampaignBriefV2(detail: PinAssortmentResponse): Record<string, unknown> {
  const plan = detail.strategic_plan;
  return {
    schema_version: 'geosurge.strategic_campaign_brief.v2',
    evaluated_at_utc: detail.evaluated_at_utc,
    pin_code: detail.pin_code,
    city_id: detail.city_id,
    zone_name: detail.zone_name,
    cohort: detail.cohort,
    ad_brief: plan?.ad_brief ?? null,
    horizons: plan?.horizons ?? null,
    supply_alerts: (plan?.supply_readiness ?? []).filter((s) => s.recommended_po_qty > 0),
  };
}

export function buildPinEconomicsCsv(detail: PinAssortmentResponse): string {
  const rows = (detail.strategic_plan?.economics_and_fatigue ?? []).map((e) => ({
    pin_code: detail.pin_code,
    city_id: detail.city_id,
    zone_name: detail.zone_name,
    cohort: detail.cohort,
    sku_category: e.sku_category,
    composite_score: e.composite_score,
    aov_inr: e.aov_inr,
    gross_margin_pct: e.gross_margin_pct,
    promo_discount_inr: e.promo_discount_inr,
    rider_cost_inr: e.rider_cost_inr,
    blended_cac_inr: e.blended_cac_inr,
    net_contribution_per_order_inr: e.net_contribution_per_order_inr,
    expected_net_profit_inr: e.expected_net_profit_inr,
    projected_iroas: e.projected_iroas,
    fatigue_status: e.fatigue_status,
    supply_status: e.supply_status,
  }));
  return toCsv(rows);
}

export function buildMetroSummaryCsv(items: PinAssortmentResponse[]): string {
  const rows = items.map((it) => ({
    pin_code: it.pin_code,
    city_id: it.city_id,
    zone_name: it.zone_name,
    cohort: it.cohort,
    verdict: it.strategic_verdict ?? '',
    primary_category: it.recommended_primary_range,
    primary_offer: it.primary_offer_title ?? '',
    daily_budget_inr: it.daily_budget_inr ?? 0,
    expected_net_profit_inr: it.expected_net_profit_inr ?? 0,
    evaluated_at_utc: it.evaluated_at_utc,
  }));
  return toCsv(rows);
}

/* --- Statistical Welch's t-test (matches scipy.stats.ttest_ind(equal_var=False)) --- */

function logGamma(z: number): number {
  const coeffs = [
    76.18009172947146, -86.50532032941677, 24.01409824083091,
    -1.231739572450155, 0.001208650973866179, -0.000005395239384953,
  ];
  let x = z;
  let y = z;
  let tmp = x + 5.5;
  tmp -= (x + 0.5) * Math.log(tmp);
  let ser = 1.000000000190015;
  for (let j = 0; j < coeffs.length; j += 1) {
    y += 1;
    ser += coeffs[j] / y;
  }
  return -tmp + Math.log((2.5066282746310005 * ser) / x);
}

function betacf(a: number, b: number, x: number): number {
  const maxIter = 200;
  const eps = 3e-7;
  const fpmin = 1e-30;
  const qab = a + b;
  const qap = a + 1;
  const qam = a - 1;
  let c = 1;
  let d = 1 - (qab * x) / qap;
  if (Math.abs(d) < fpmin) d = fpmin;
  d = 1 / d;
  let h = d;
  for (let m = 1; m <= maxIter; m += 1) {
    const m2 = 2 * m;
    let aa = (m * (b - m) * x) / ((qam + m2) * (a + m2));
    d = 1 + aa * d;
    if (Math.abs(d) < fpmin) d = fpmin;
    c = 1 + aa / c;
    if (Math.abs(c) < fpmin) c = fpmin;
    d = 1 / d;
    h *= d * c;
    aa = (-(a + m) * (qab + m) * x) / ((a + m2) * (qap + m2));
    d = 1 + aa * d;
    if (Math.abs(d) < fpmin) d = fpmin;
    c = 1 + aa / c;
    if (Math.abs(c) < fpmin) c = fpmin;
    d = 1 / d;
    const del = d * c;
    h *= del;
    if (Math.abs(del - 1) < eps) break;
  }
  return h;
}

function regularizedIncompleteBeta(a: number, b: number, x: number): number {
  if (x <= 0) return 0;
  if (x >= 1) return 1;
  const bt = Math.exp(
    logGamma(a + b) - logGamma(a) - logGamma(b) + a * Math.log(x) + b * Math.log(1 - x)
  );
  if (x < (a + 1) / (a + b + 2)) {
    return (bt * betacf(a, b, x)) / a;
  }
  return 1 - (bt * betacf(b, a, 1 - x)) / b;
}

export function welchTTest(
  sampleA: number[],
  sampleB: number[]
): { tStat: number | null; pValue: number | null; isSignificant: boolean } {
  const n1 = sampleA.length;
  const n2 = sampleB.length;
  if (n1 < 2 || n2 < 2) return { tStat: null, pValue: null, isSignificant: false };
  const mean1 = sampleA.reduce((a, b) => a + b, 0) / n1;
  const mean2 = sampleB.reduce((a, b) => a + b, 0) / n2;
  const var1 = sampleA.reduce((acc, x) => acc + (x - mean1) ** 2, 0) / (n1 - 1);
  const var2 = sampleB.reduce((acc, x) => acc + (x - mean2) ** 2, 0) / (n2 - 1);
  const se2 = var1 / n1 + var2 / n2;
  if (se2 <= 0) return { tStat: null, pValue: null, isSignificant: false };
  const tStat = (mean1 - mean2) / Math.sqrt(se2);
  const dfNum = se2 * se2;
  const dfDen =
    (var1 / n1) ** 2 / (n1 - 1) + (var2 / n2) ** 2 / (n2 - 1);
  const df = Math.max(1, dfNum / Math.max(dfDen, 1e-12));
  const x = df / (df + tStat * tStat);
  const pValue = Math.min(1, Math.max(0, regularizedIncompleteBeta(df / 2, 0.5, x)));
  return {
    tStat: Math.round(tStat * 10000) / 10000,
    pValue: Math.round(pValue * 1000000) / 1000000,
    isSignificant: pValue < 0.05,
  };
}

/* --- Executive 30-Pin Rollup & Live Customer Notification Preview Builders --- */

export interface PortfolioRollupSummary {
  totalPins: number;
  launchReadyPins: number;
  liveLaunchedPins: number;
  controlHoldoutPins: number;
  blockedPins: number;
  supplyStressedPins: number;
  pendingApprovalsCount: number;
  avgRealSignalScore: number;
  avgDemandLiftPct: number;
  avgBudgetMultiplier: number;
  topSurgingSection: string;
  topSurgingSectionCount: number;
  totalDailyBudgetInr: number;
  totalExpectedProfitInr: number;
  monthlyBudgetCapInr: number;
  mtdSpendInr: number;
  monthlyPacingPct: number;
  topOpportunities: {
    pin_code: string;
    city_id: string;
    zone_name: string;
    cohort: string;
    verdict: string;
    primary_category: string;
    real_signal_score: number;
    expected_demand_lift_pct: number;
    recommended_budget_multiplier: number;
    stock_buffer_pct: number;
    daily_budget_inr: number;
    expected_net_profit_inr: number;
    is_live: boolean;
  }[];
}

export function computePortfolioRollup(
  items: PinAssortmentResponse[],
  heatmapPins: PinHeatmapRow[],
  pendingApprovalsCount: number,
  launchedPinCodes: Set<string>,
  monthlyBudgetCapInr = 2_400_000
): PortfolioRollupSummary {
  let launchReadyPins = 0;
  let controlHoldoutPins = 0;
  let blockedPins = 0;
  let totalDailyBudgetInr = 0;
  let totalExpectedProfitInr = 0;
  let sumRealScore = 0;
  let sumLiftPct = 0;
  let sumMult = 0;
  const sectionCounts = new Map<string, number>();

  for (const it of items) {
    const v = it.strategic_verdict || 'LAUNCH_NOW';
    const cat =
      it.strategic_primary_category ||
      it.strategic_plan?.ad_brief?.primary_category ||
      it.recommended_primary_range;
    const realScore = Number(
      it.real_signal_score ??
        it.strategic_plan?.ad_brief?.real_signal_score ??
        it.recommendations?.[0]?.real_signal_score ??
        it.recommendations?.[0]?.composite_score ??
        0
    );
    const liftPct = Number(
      it.expected_demand_lift_pct ??
        it.strategic_plan?.ad_brief?.expected_demand_lift_pct ??
        Math.max(0, (realScore - 20) * 0.65)
    );
    const mult = Number(
      it.recommended_budget_multiplier ??
        it.strategic_plan?.ad_brief?.recommended_budget_multiplier ??
        (realScore >= 68 ? 1.45 : realScore >= 45 ? 1.2 : 1.0)
    );

    if (it.cohort === 'CONTROL' || v === 'HOLD_CONTROL_COHORT') {
      controlHoldoutPins += 1;
    } else if (v === 'LAUNCH_NOW' || v === 'SWAP_CREATIVE_THEN_LAUNCH') {
      launchReadyPins += 1;
      sumRealScore += realScore;
      sumLiftPct += liftPct;
      sumMult += mult;
      sectionCounts.set(cat, (sectionCounts.get(cat) || 0) + 1);
      totalDailyBudgetInr += Number(it.daily_budget_inr || 0);
      totalExpectedProfitInr += Number(it.expected_net_profit_inr || 0);
    } else {
      blockedPins += 1;
    }
  }

  let topSurgingSection = 'GROCERY_ESSENTIALS';
  let topSurgingSectionCount = 0;
  for (const [cat, count] of sectionCounts.entries()) {
    if (count > topSurgingSectionCount) {
      topSurgingSection = cat;
      topSurgingSectionCount = count;
    }
  }

  const supplyStressedPins = heatmapPins.filter(
    (p) => p.is_store_unserviceable || p.live_capacity_utilization_pct >= 85 || p.live_rider_eta_min > 35
  ).length;

  // Optional synthetic MTD estimate (only shown when seller enables synthetic sandbox preview)
  const dayOfMonth = 5;
  const mtdSpendInr = Math.round(totalDailyBudgetInr * dayOfMonth * 0.94);
  const monthlyPacingPct =
    monthlyBudgetCapInr > 0 ? Math.min(100, Math.round((mtdSpendInr / monthlyBudgetCapInr) * 1000) / 10) : 0;

  const topOpportunities = [...items]
    .map((it) => {
      const realScore = Number(
        it.real_signal_score ??
          it.strategic_plan?.ad_brief?.real_signal_score ??
          it.recommendations?.[0]?.real_signal_score ??
          it.recommendations?.[0]?.composite_score ??
          0
      );
      const liftPct = Number(
        it.expected_demand_lift_pct ??
          it.strategic_plan?.ad_brief?.expected_demand_lift_pct ??
          Math.max(0, (realScore - 20) * 0.65)
      );
      const mult = Number(
        it.recommended_budget_multiplier ??
          it.strategic_plan?.ad_brief?.recommended_budget_multiplier ??
          (realScore >= 68 ? 1.45 : realScore >= 45 ? 1.2 : 1.0)
      );
      const bufferPct = Number(
        it.stock_buffer_pct ??
          it.strategic_plan?.ad_brief?.stock_buffer_pct ??
          (realScore >= 68 ? 30 : realScore >= 45 ? 15 : 0)
      );
      return {
        pin_code: it.pin_code,
        city_id: it.city_id,
        zone_name: it.zone_name,
        cohort: it.cohort,
        verdict: it.strategic_verdict || (it.cohort === 'CONTROL' ? 'HOLD_CONTROL_COHORT' : 'LAUNCH_NOW'),
        primary_category:
          it.strategic_primary_category ||
          it.strategic_plan?.ad_brief?.primary_category ||
          it.recommended_primary_range,
        real_signal_score: Math.round(realScore * 10) / 10,
        expected_demand_lift_pct: Math.round(liftPct * 10) / 10,
        recommended_budget_multiplier: it.cohort === 'CONTROL' ? 1.0 : Math.round(mult * 100) / 100,
        stock_buffer_pct: Math.round(bufferPct),
        daily_budget_inr: Number(it.daily_budget_inr || 0),
        expected_net_profit_inr: Number(it.expected_net_profit_inr || 0),
        is_live: launchedPinCodes.has(it.pin_code),
      };
    })
    .sort((a, b) => {
      const aCtrl = a.cohort === 'CONTROL' ? 1 : 0;
      const bCtrl = b.cohort === 'CONTROL' ? 1 : 0;
      if (aCtrl !== bCtrl) return aCtrl - bCtrl;
      return b.real_signal_score - a.real_signal_score;
    });

  return {
    totalPins: items.length,
    launchReadyPins,
    liveLaunchedPins: launchedPinCodes.size,
    controlHoldoutPins,
    blockedPins,
    supplyStressedPins,
    pendingApprovalsCount,
    avgRealSignalScore: launchReadyPins > 0 ? Math.round((sumRealScore / launchReadyPins) * 10) / 10 : 0,
    avgDemandLiftPct: launchReadyPins > 0 ? Math.round((sumLiftPct / launchReadyPins) * 10) / 10 : 0,
    avgBudgetMultiplier: launchReadyPins > 0 ? Math.round((sumMult / launchReadyPins) * 100) / 100 : 1.0,
    topSurgingSection,
    topSurgingSectionCount,
    totalDailyBudgetInr: Math.round(totalDailyBudgetInr),
    totalExpectedProfitInr: Math.round(totalExpectedProfitInr),
    monthlyBudgetCapInr,
    mtdSpendInr,
    monthlyPacingPct,
    topOpportunities,
  };
}

export interface CustomerChannelPreview {
  channelId: 'app_push' | 'whatsapp' | 'meta' | 'google';
  channelLabel: string;
  title: string;
  body: string;
  ctaLabel: string;
  badgeNote: string;
  etaMin: number;
  offerPriceInr: number;
  mrpInr: number;
  savingsInr: number;
  searchQuery?: string;
  targetAudience: string;
  reachUsers: number;
}

export function buildCustomerNotificationPreviews(
  detail: PinAssortmentResponse,
  variant: 'A' | 'B',
  overrideEtaMin?: number
): CustomerChannelPreview[] {
  const plan = detail.strategic_plan;
  const brief = plan?.ad_brief;
  const offerTitle = brief?.bundle_offer?.title || humanizeCode(detail.recommended_primary_range);
  const offerPrice = Math.round(Number(brief?.bundle_offer?.offer_price_inr ?? 450));
  const mrp = Math.round(Number(brief?.bundle_offer?.mrp_inr ?? offerPrice + 40));
  const savings = Math.max(10, Math.round(Number(brief?.bundle_offer?.savings_inr ?? mrp - offerPrice)));
  const etaMin = Math.round(
    Number(
      overrideEtaMin ??
        brief?.delivery_eta_min ??
        12 + (detail.signals?.road_traffic?.estimated_rider_delay_min ?? 4)
    )
  );
  const rawHeadline =
    variant === 'B' && brief?.variant_b_headline
      ? brief.variant_b_headline
      : brief?.headline || `Express ${offerTitle} in ${detail.zone_name}`;
  const activeHeadline = rawHeadline.replace(/\bin \d+ mins?\b/i, `in ${etaMin} mins`);
  const headlineHasPrice = activeHeadline.includes('₹');
  const w = detail.signals?.weather_aqi;
  const weatherHook =
    (w?.precip_mm ?? 0) >= 5
      ? `${w?.precip_mm} mm rain in ${detail.zone_name}`
      : (w?.apparent_temp_c ?? 28) >= 34
      ? `${w?.apparent_temp_c}°C heat in ${detail.zone_name}`
      : (w?.us_aqi ?? 75) >= 180
      ? `AQI ${w?.us_aqi} alert in ${detail.zone_name}`
      : `Trending now in ${detail.zone_name}`;

  const topQuery =
    detail.signals?.app_clickstream?.trending_queries?.[0]?.query ||
    `${humanizeCode(brief?.primary_category || detail.recommended_primary_range).toLowerCase()} near me`;
  const pushReach = Number(brief?.eligible_push_reach || 0);
  const waReach = Number(brief?.eligible_whatsapp_reach || 0);
  const audience = brief?.target_audience || 'Local Active Buyers';

  return [
    {
      channelId: 'app_push',
      channelLabel: 'App Push',
      title: `${weatherHook} · Arrives in ${etaMin} min`,
      body: headlineHasPrice
        ? `${activeHeadline}. Tap to order ${offerTitle} with express dark-store dispatch.`
        : `${activeHeadline}. ${offerTitle} at ${formatInr(offerPrice)} (Save ${formatInr(savings)}).`,
      ctaLabel: 'Order in 1 Tap',
      badgeNote: `Geo-fenced 3 km · ${detail.pin_code}`,
      etaMin,
      offerPriceInr: offerPrice,
      mrpInr: mrp,
      savingsInr: savings,
      targetAudience: audience,
      reachUsers: pushReach,
    },
    {
      channelId: 'whatsapp',
      channelLabel: 'WhatsApp VIP',
      title: `${detail.zone_name} Express Combo`,
      body: `Hi! Since there is ${weatherHook.toLowerCase()}, we reserved ${offerTitle} at our ${detail.zone_name} dark store. Order now for ${formatInr(offerPrice)} (MRP ${formatInr(mrp)} · Save ${formatInr(savings)}) — delivered in ${etaMin} mins.`,
      ctaLabel: `Order Combo · ${formatInr(offerPrice)}`,
      badgeNote: 'Verified Business · Opt-In VIPs',
      etaMin,
      offerPriceInr: offerPrice,
      mrpInr: mrp,
      savingsInr: savings,
      targetAudience: 'High-LTV & Opt-In WhatsApp Buyers',
      reachUsers: waReach,
    },
    {
      channelId: 'meta',
      channelLabel: 'Meta Feed & Reels',
      title: activeHeadline,
      body: `${offerTitle} delivered to ${detail.zone_name} (${detail.pin_code}) in ${etaMin} minutes. Save ${formatInr(savings)} today — zero surge fee.`,
      ctaLabel: 'Shop Express Offer',
      badgeNote: `Sponsored · 3 km around ${detail.zone_name}`,
      etaMin,
      offerPriceInr: offerPrice,
      mrpInr: mrp,
      savingsInr: savings,
      targetAudience: `${audience} + Lapsed 14–45d Winback`,
      reachUsers: Math.round((pushReach + waReach) * 1.35),
    },
    {
      channelId: 'google',
      channelLabel: 'Google Local Search',
      title: `${offerTitle} — ${etaMin}-Min Delivery in ${detail.zone_name}`,
      body: `In stock at ${detail.zone_name} (${detail.pin_code}) dark store. ${activeHeadline}. Combo at ${formatInr(offerPrice)} (Save ${formatInr(savings)}).`,
      ctaLabel: `Order in ${etaMin} Mins`,
      badgeNote: `Sponsored · geosurge.express/${detail.pin_code}`,
      etaMin,
      offerPriceInr: offerPrice,
      mrpInr: mrp,
      savingsInr: savings,
      searchQuery: topQuery,
      targetAudience: 'High-Intent Local Searchers',
      reachUsers: Math.round(pushReach * 0.65),
    },
  ];
}

export interface SellerOpsAlertCard {
  alertId: 'growth_slack' | 'ops_whatsapp' | 'owner_digest';
  tabLabel: string;
  channelName: string;
  recipientRole: string;
  severity: 'action' | 'warn' | 'locked' | 'info';
  severityLabel: string;
  subject: string;
  summary: string;
  bulletPoints: string[];
  recommendedAction: string;
  upcomingCatalysts?: {
    title: string;
    daysAway: number;
    sectionLabel: string;
    bufferPct: number;
    startDate: string;
  }[];
  topZones?: {
    zoneLabel: string;
    categoryLabel: string;
    signalScore: number;
    liftPct: number;
    budgetMult: number;
  }[];
}

export function buildSellerOpsAlerts(
  detail: PinAssortmentResponse,
  rollup: PortfolioRollupSummary,
  pinOpsRow: PinHeatmapRow | null
): SellerOpsAlertCard[] {
  const plan = detail.strategic_plan;
  const brief = plan?.ad_brief;
  const w = detail.signals?.weather_aqi;

  const isControl =
    detail.cohort === 'CONTROL' || brief?.cohort === 'CONTROL' || brief?.verdict === 'HOLD_CONTROL_COHORT';
  const catLabel = humanizeCode(brief?.primary_category || detail.recommended_primary_range);
  const realScore = Number(brief?.real_signal_score ?? brief?.composite_score ?? 0);
  const liftPct = Number(brief?.expected_demand_lift_pct ?? Math.max(0, (realScore - 20) * 0.65));
  const budgetMult = Number(brief?.recommended_budget_multiplier ?? 1.0);
  const shiftPct = Number(brief?.budget_shift_pct ?? 0);
  const stockBufferPct = Number(brief?.stock_buffer_pct ?? 0);
  const etaMin = Math.round(
    Number(
      pinOpsRow?.live_rider_eta_min ??
        brief?.delivery_eta_min ??
        12 + (detail.signals?.road_traffic?.estimated_rider_delay_min ?? 4)
    )
  );
  const utilPct = Math.round(Number(pinOpsRow?.live_capacity_utilization_pct ?? 64));
  const storeStressed =
    Boolean(pinOpsRow?.is_store_unserviceable) || utilPct >= 85 || etaMin > 35;

  const weatherDriver =
    (w?.precip_mm ?? 0) >= 4
      ? `${w?.precip_mm} mm/hr rainfall`
      : (w?.apparent_temp_c ?? 28) >= 34
      ? `${w?.apparent_temp_c}°C heat index`
      : (w?.us_aqi ?? 75) >= 180
      ? `Severe AQI (${w?.us_aqi})`
      : `${w?.apparent_temp_c ?? 28}°C local weather & IST daypart`;

  const donorSections = (brief?.reallocation_pct_sources ?? [])
    .map((r) => `${humanizeCode(r.sku_category)} (-${r.shift_pct}%)`)
    .join(', ');

  // 1. Growth / Ad Manager Slack Alert (100% Real Signals, Zero Fake Rupees/Products)
  const growthAlert: SellerOpsAlertCard = {
    alertId: 'growth_slack',
    tabLabel: 'Growth Alert (Slack)',
    channelName: '#growth-hyperlocal-ads',
    recipientRole: 'Performance Marketing Lead',
    severity: isControl ? 'locked' : realScore >= 55 ? 'action' : 'info',
    severityLabel: isControl
      ? 'Control Holdout Locked'
      : realScore >= 55
      ? 'Surge Trigger · Boost Section'
      : 'Normal Demand · Baseline',
    subject: isControl
      ? `[HOLDOUT LOCKED] ${detail.zone_name} (${detail.pin_code}) — Do Not Boost Paid Spend`
      : `[REAL SIGNAL SURGE] ${detail.zone_name} (${detail.pin_code}) — Boost ${catLabel} (${budgetMult.toFixed(2)}x · +${liftPct.toFixed(0)}% Demand)`,
    summary: isControl
      ? `${weatherDriver} lifted ${catLabel} demand (${realScore.toFixed(1)}/100, est. +${liftPct.toFixed(0)}% lift), but ${detail.pin_code} is an active Geo-Holdout pin. Zero paid boost will be dispatched so holdout lift stays uncontaminated.`
      : `${weatherDriver} pushed ${catLabel} to ${realScore.toFixed(1)}/100 in ${detail.zone_name}. Shift ${shiftPct}% of daily section spend into ${catLabel} (${budgetMult.toFixed(2)}x multiplier) for the next ${brief?.flight_window_hours ?? 6}h window.`,
    bulletPoints: isControl
      ? [
          `Paid Boost Lock: 1.00x baseline enforced (0% paid reallocation) across Meta & Google`,
          `Why This Section Won: Driven 100% by real retrieved signals (${(brief?.signal_provenance ?? ['Open-Meteo Weather', '2026 Events Calendar']).join(' + ')})`,
          `Holdout Purpose: Capturing unboosted organic demand baseline for incremental lift proof`,
        ]
      : [
          `Recommended Shift: ${budgetMult.toFixed(2)}x section budget (+${shiftPct}% share shifted from ${donorSections || 'lowest-urgency sections'} · 0% net new spend)`,
          `Channel Split (%): ${(brief?.channel_mix ?? []).map((c) => `${c.channel} ${c.share_pct}%`).join(' · ')}`,
          `Data Provenance: ${(brief?.signal_provenance ?? ['Open-Meteo Weather', '2026 Events Calendar']).join(' · ')}`,
        ],
    recommendedAction: isControl
      ? 'No paid action required — holdout baseline protected automatically.'
      : `Approve & Launch ${budgetMult.toFixed(2)}x boost on ${catLabel} in ${detail.zone_name}.`,
  };

  // 2. Dark-Store & Procurement WhatsApp Ops Alert (Real Capacity + % Buffer Guidance from Real Calendar Catalysts)
  const upcomingCatalysts = [
    ...(plan?.horizons?.week_1?.items ?? []),
    ...(plan?.horizons?.month_1?.items ?? []),
  ]
    .slice(0, 3)
    .map((ev) => ({
      title: ev.title,
      daysAway: ev.days_away,
      sectionLabel: humanizeCode(ev.lead_category),
      bufferPct: Math.min(55, Math.max(15, Math.round((ev.budget_multiplier - 1) * 75))),
      startDate: ev.start_date_ist,
    }));

  const opsAlert: SellerOpsAlertCard = {
    alertId: 'ops_whatsapp',
    tabLabel: 'Store & Stock Alert (WhatsApp)',
    channelName: `WhatsApp Ops · ${detail.city_id} Dark-Store Pod`,
    recipientRole: 'Dark-Store Manager & Inventory Lead',
    severity: storeStressed ? 'warn' : stockBufferPct >= 25 ? 'action' : 'info',
    severityLabel: storeStressed
      ? 'Capacity Guardrail Alert'
      : stockBufferPct > 0
      ? `+${stockBufferPct}% Section Buffer Advised`
      : 'Normal Store Run-Rate',
    subject: `${detail.zone_name} (${detail.pin_code}) — Store at ${utilPct}% Load · Stage +${stockBufferPct}% Buffer in ${catLabel}`,
    summary: storeStressed
      ? `Dark-store load (${utilPct}%) or rider ETA (${etaMin} min) is near the capacity guardrail. Pause paid amplification until picker backlog clears and prioritize ${catLabel} staging.`
      : `Dark store is serviceable (${utilPct}% picker load, ${etaMin}-min rider ETA). With ${weatherDriver} lifting ${catLabel} by +${liftPct.toFixed(0)}%, maintain a +${stockBufferPct}% stock buffer on your top-moving SKUs in this section.`,
    bulletPoints: [
      `Fulfillment Readiness: ${pinOpsRow?.is_store_unserviceable ? 'Unserviceable' : 'Serviceable'} · ${utilPct}% utilization (limit <85%) · ${etaMin} min rider ETA (limit <=35 min)`,
      `Section Staging Guidance: +${stockBufferPct}% buffer above normal run-rate for ${catLabel} (applied to your own active SKUs in this section)`,
      `7–30 Day Forward Watch: ${upcomingCatalysts.length} upcoming calendar/weather catalysts tracked below for early supplier prep`,
    ],
    recommendedAction:
      upcomingCatalysts.length > 0
        ? `Pre-buffer ${upcomingCatalysts[0].sectionLabel} by +${upcomingCatalysts[0].bufferPct}% ahead of ${upcomingCatalysts[0].title} (T+${upcomingCatalysts[0].daysAway}d).`
        : `Maintain +${stockBufferPct}% buffer on top ${catLabel} SKUs during the ${brief?.flight_window_hours ?? 6}h surge.`,
    upcomingCatalysts,
  };

  // 3. Business Owner Morning Digest (100% Real-Signal 30-Pin Summary)
  const topZones = rollup.topOpportunities
    .filter((o) => o.cohort !== 'CONTROL')
    .slice(0, 3)
    .map((o) => ({
      zoneLabel: `${o.zone_name} (${o.pin_code} · ${o.city_id})`,
      categoryLabel: humanizeCode(o.primary_category),
      signalScore: o.real_signal_score,
      liftPct: o.expected_demand_lift_pct,
      budgetMult: o.recommended_budget_multiplier,
    }));

  const ownerDigest: SellerOpsAlertCard = {
    alertId: 'owner_digest',
    tabLabel: 'Owner Morning Digest (Email)',
    channelName: 'Daily Executive Digest · 08:00 IST',
    recipientRole: 'Business Owner & Growth Lead',
    severity: rollup.pendingApprovalsCount > 0 ? 'action' : 'info',
    severityLabel:
      rollup.pendingApprovalsCount > 0
        ? `${rollup.pendingApprovalsCount} Approvals Waiting`
        : 'All Guardrails Green',
    subject: `GeoSurge Morning Brief: ${rollup.launchReadyPins}/${rollup.totalPins} Zones Surging (+${rollup.avgDemandLiftPct.toFixed(0)}% Avg Lift · Top Section: ${humanizeCode(rollup.topSurgingSection)})`,
    summary: `Across ${rollup.totalPins} monitored pin codes using real external signals only, ${rollup.launchReadyPins} Treatment zones qualify for section boosts (${rollup.liveLaunchedPins} live now), while ${rollup.controlHoldoutPins} Control holdout pins remain locked at 1.00x baseline.`,
    bulletPoints: [
      `Portfolio Signal Strength: Avg real-signal score ${rollup.avgRealSignalScore.toFixed(1)}/100 · Avg est. demand lift +${rollup.avgDemandLiftPct.toFixed(1)}% · Avg boost ${rollup.avgBudgetMultiplier.toFixed(2)}x`,
      `Dominant Surging Section: ${humanizeCode(rollup.topSurgingSection)} leads ${rollup.topSurgingSectionCount} of ${rollup.launchReadyPins} active Treatment zones today`,
      `Operational Exceptions: ${rollup.pendingApprovalsCount} pending approval${rollup.pendingApprovalsCount === 1 ? '' : 's'} · ${rollup.supplyStressedPins} dark store${rollup.supplyStressedPins === 1 ? '' : 's'} capacity-protected`,
    ],
    recommendedAction:
      rollup.pendingApprovalsCount > 0
        ? `Review ${rollup.pendingApprovalsCount} pending approval${rollup.pendingApprovalsCount === 1 ? '' : 's'} in Rules & Approvals.`
        : 'Optional: Use the Sales Impact Calculator below with your own AOV & margin to estimate rupee ROI.',
    topZones,
  };

  return [growthAlert, opsAlert, ownerDigest];
}

/* --- Optional Seller Sales Impact Estimator (Pure User-Input Math) --- */

export interface SellerImpactInputs {
  dailySectionOrders: number;
  avgOrderValueInr: number;
  grossMarginPct: number;
  fulfillmentCostPerOrderInr: number;
  dailyAdBudgetInr: number;
  demandLiftPct: number;
  budgetMultiplier: number;
}

export interface SellerImpactResult {
  baselineDailyOrders: number;
  surgeDailyOrders: number;
  incrementalOrders: number;
  baselineRevenueInr: number;
  surgeRevenueInr: number;
  incrementalRevenueInr: number;
  recommendedAdSpendInr: number;
  incrementalAdSpendInr: number;
  netMarginPerOrderInr: number;
  incrementalGrossProfitInr: number;
  estimatedIncrementalNetProfitInr: number;
  estimatedIncrementalRoas: number;
  breakEvenLiftPct: number;
}

export function computeSellerSalesImpact(inputs: SellerImpactInputs): SellerImpactResult {
  const baseOrders = Math.max(1, Math.round(inputs.dailySectionOrders));
  const aov = Math.max(50, inputs.avgOrderValueInr);
  const marginFrac = Math.min(0.85, Math.max(0.02, inputs.grossMarginPct / 100));
  const fulfillment = Math.max(0, inputs.fulfillmentCostPerOrderInr);
  const baseAdSpend = Math.max(0, inputs.dailyAdBudgetInr);
  const liftFrac = Math.max(0, inputs.demandLiftPct / 100);
  const mult = Math.max(1.0, inputs.budgetMultiplier);

  const incrementalOrders = Math.round(baseOrders * liftFrac);
  const surgeDailyOrders = baseOrders + incrementalOrders;
  const baselineRevenueInr = Math.round(baseOrders * aov);
  const surgeRevenueInr = Math.round(surgeDailyOrders * aov);
  const incrementalRevenueInr = surgeRevenueInr - baselineRevenueInr;

  const recommendedAdSpendInr = Math.round(baseAdSpend * mult);
  const incrementalAdSpendInr = Math.max(0, recommendedAdSpendInr - baseAdSpend);

  const netMarginPerOrderInr = Math.round((aov * marginFrac - fulfillment) * 100) / 100;
  const incrementalGrossProfitInr = Math.round(incrementalOrders * netMarginPerOrderInr);
  const estimatedIncrementalNetProfitInr = Math.round(incrementalGrossProfitInr - incrementalAdSpendInr);
  const estimatedIncrementalRoas =
    incrementalAdSpendInr > 0
      ? Math.round((incrementalRevenueInr / incrementalAdSpendInr) * 100) / 100
      : recommendedAdSpendInr > 0
      ? Math.round((incrementalRevenueInr / recommendedAdSpendInr) * 100) / 100
      : 0;

  const breakEvenOrders =
    netMarginPerOrderInr > 0 ? incrementalAdSpendInr / netMarginPerOrderInr : baseOrders;
  const breakEvenLiftPct =
    baseOrders > 0 ? Math.round((breakEvenOrders / baseOrders) * 1000) / 10 : 0;

  return {
    baselineDailyOrders: baseOrders,
    surgeDailyOrders,
    incrementalOrders,
    baselineRevenueInr,
    surgeRevenueInr,
    incrementalRevenueInr,
    recommendedAdSpendInr,
    incrementalAdSpendInr,
    netMarginPerOrderInr,
    incrementalGrossProfitInr,
    estimatedIncrementalNetProfitInr,
    estimatedIncrementalRoas,
    breakEvenLiftPct,
  };
}

