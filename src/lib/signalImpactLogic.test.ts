import assert from 'node:assert/strict';
import test from 'node:test';
import {
  computeWaterfallBarWidthPct,
  filterStreamEvents,
  formatAgeLabel,
  formatConclusionDiffSummary,
  formatSignedPoints,
  getSourceTagMeta,
  summarizeSourceTagCounts,
} from './signalImpactLogic.ts';
import type { ConclusionDiff, StreamSignalEvent } from './types.ts';

function makeEvent(overrides: Partial<StreamSignalEvent>): StreamSignalEvent {
  return {
    event_id: 'evt-1',
    schema_version: '1.0',
    connector_name: 'geosurge-connector-weather',
    kafka_topic: 'signals.weather.momentum',
    signal_pillar: 'weather_momentum',
    pillar_label: 'Weather Momentum & 7-Day Anomaly',
    event_key: 'wx-1',
    city_id: 'BLR',
    pin_code: '560034',
    data_source: 'open_meteo_forecast_7d',
    source_tag: 'LIVE_WEB',
    severity_score: 0.85,
    numeric_value: 18.2,
    numeric_unit: 'mm_3h',
    headline_summary: 'Incoming 18.2mm rain in next 3h',
    target_section: 'RAINWEAR_UMBRELLA',
    top_delta_pts: 22.4,
    effective_deltas: { RAINWEAR_UMBRELLA: 22.4 },
    decay_pct: 96.5,
    age_minutes: 4,
    half_life_minutes: 180,
    event_ts_utc: '2026-07-15T12:00:00+00:00',
    ingested_at_utc: '2026-07-15T12:00:02+00:00',
    expires_at_utc: '2026-07-15T18:00:00+00:00',
    is_expired: false,
    ...overrides,
  };
}

test('formatSourceTagMeta maps every provenance tag cleanly', () => {
  assert.equal(getSourceTagMeta('LIVE_WEB').dotColor, '#16A34A');
  assert.equal(getSourceTagMeta('CAUSAL_SYNTHETIC').dotColor, '#D97706');
  assert.equal(getSourceTagMeta('LIVE_DOCKER_ML').dotColor, '#4F46E5');
  assert.equal(getSourceTagMeta('LIVE_DOCKER_OPS').dotColor, '#0F766E');
});

test('formatSignedPoints and formatAgeLabel handle zero, veto, and durations', () => {
  assert.equal(formatSignedPoints(14.25), '+14.3 pts');
  assert.equal(formatSignedPoints(-8.5), '-8.5 pts');
  assert.equal(formatSignedPoints(0), '0.0 pts');
  assert.equal(formatSignedPoints(-60, true), 'VETO');
  assert.equal(formatAgeLabel(0.2), 'Just now');
  assert.equal(formatAgeLabel(14), '14m ago');
  assert.equal(formatAgeLabel(75), '1h 15m ago');
});

test('computeWaterfallBarWidthPct clamps proportionally and maxes out vetoes', () => {
  assert.equal(computeWaterfallBarWidthPct({ winner_delta_pts: -60, is_veto: true }, 25), 100);
  assert.equal(computeWaterfallBarWidthPct({ winner_delta_pts: 12.5, is_veto: false }, 25), 50);
  assert.equal(computeWaterfallBarWidthPct({ winner_delta_pts: 0, is_veto: false }, 25), 0);
});

test('filterStreamEvents filters by source tag and connector/headline search query', () => {
  const events: StreamSignalEvent[] = [
    makeEvent({ event_id: '1', source_tag: 'LIVE_WEB', connector_name: 'geosurge-connector-weather' }),
    makeEvent({
      event_id: '2',
      source_tag: 'CAUSAL_SYNTHETIC',
      connector_name: 'geosurge-connector-market-pulse',
      kafka_topic: 'signals.market.competition',
      headline_summary: 'Rival ETA collapsed to 44 min',
    }),
    makeEvent({
      event_id: '3',
      source_tag: 'LIVE_DOCKER_OPS',
      connector_name: 'geosurge-connector-wms',
      kafka_topic: 'signals.wms.inventory',
      headline_summary: 'Dark-store stock cover healthy',
    }),
  ];

  assert.equal(filterStreamEvents(events, 'ALL', '').length, 3);
  assert.equal(filterStreamEvents(events, 'LIVE_WEB', '').length, 1);
  assert.equal(filterStreamEvents(events, 'ALL', 'market-pulse').length, 1);
  assert.equal(filterStreamEvents(events, 'CAUSAL_SYNTHETIC', '44 min').length, 1);
  assert.equal(filterStreamEvents(events, 'LIVE_WEB', '44 min').length, 0);

  const counts = summarizeSourceTagCounts(events);
  assert.equal(counts.ALL, 3);
  assert.equal(counts.LIVE_WEB, 1);
  assert.equal(counts.CAUSAL_SYNTHETIC, 1);
  assert.equal(counts.LIVE_DOCKER_OPS, 1);
});

test('formatConclusionDiffSummary distinguishes baseline, shifted winner, and circuit breaker veto', () => {
  const flipped: ConclusionDiff = {
    has_active_overrides: true,
    winner_changed: true,
    baseline_winner_section: 'SNACKS_PARTY',
    current_winner_section: 'PHARMA_OTC_WELLNESS',
    baseline_winner_score: 52.0,
    current_winner_score: 76.5,
    score_delta: 24.5,
    baseline_demand_lift_pct: 36.8,
    current_demand_lift_pct: 59.3,
    demand_lift_delta_pct: 22.5,
    baseline_budget_multiplier: 1.55,
    current_budget_multiplier: 1.99,
    budget_multiplier_delta: 0.44,
    deciding_pillar: 'Local Disruptions, Outages & Health',
    circuit_breaker_triggered: false,
  };

  const summary = formatConclusionDiffSummary(flipped);
  assert.equal(summary.tone, 'shifted');
  assert.equal(summary.statusLabel, 'Live Signal Flipped Winning Section');
  assert.equal(summary.scoreDeltaText, '+24.5 pts');
  assert.equal(summary.liftDeltaText, '+22.5%');
  assert.equal(summary.budgetDeltaText, '+0.44x');
  assert.match(summary.winnerTransition, /→/);

  const vetoed = formatConclusionDiffSummary({ ...flipped, circuit_breaker_triggered: true });
  assert.equal(vetoed.tone, 'veto');
  assert.equal(vetoed.statusLabel, 'Circuit Breaker Pivot Active');
});
