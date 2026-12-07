import React, { useMemo, useState } from 'react';
import {
  CartesianGrid,
  Legend,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import { explainIncrementality, formatInr, humanizeCode } from '../lib/geosurgeLogic.ts';
import type {
  AdRule,
  IncrementalityResponse,
  PinHeatmapRow,
  SandboxCampaign,
  SystemHealthResponse,
  WebhookAuditItem,
} from '../lib/types.ts';
import { StatusText } from './StatusText.tsx';

interface IroasPipelineViewProps {
  incrementality: IncrementalityResponse | null;
  windowDays: number;
  onChangeWindowDays: (days: number) => void;
  health: SystemHealthResponse | null;
  pins: PinHeatmapRow[];
  rules: AdRule[];
  logs: WebhookAuditItem[];
  campaigns: SandboxCampaign[];
}

const SERVICE_DESCRIPTIONS: Record<string, string> = {
  postgres: 'Hysteresis rules, pin state (IDLE/BOOST_ACTIVE/COOLDOWN), spend caps, approvals, and audit logs.',
  clickhouse: 'Sub-50ms demand scores, 15m live order velocity, and Treatment vs. Control GMV analytics.',
  kafka: 'Real-time event bus streaming batched Open-Meteo weather, local events, and POS orders.',
  iceberg_rest: 'Medallion Bronze, Silver, and Gold lakehouse catalog for historical training and features.',
  seaweedfs: 'S3-compatible object store for Parquet lakehouse files, Spark checkpoints, and LightGBM artifacts.',
  ad_sandbox: 'Meta v27.0 and Google Ads v26 mock receiver verifying HMAC-SHA256 signatures and budgets.',
};

export const IroasPipelineView: React.FC<IroasPipelineViewProps> = ({
  incrementality,
  windowDays,
  onChangeWindowDays,
  health,
  pins,
  rules,
  logs,
  campaigns,
}) => {
  const [showTechHealth, setShowTechHealth] = useState(false);
  const verdict = incrementality ? explainIncrementality(incrementality) : null;

  const chartSeries = useMemo(() => {
    if (!incrementality?.hourly_series?.length) return [];
    const byHour = new Map<
      string,
      { label: string; ts: string; treatmentGmv: number; controlGmv: number; treatmentOrders: number; controlOrders: number }
    >();
    const sorted = [...incrementality.hourly_series].sort((a, b) => a.hour_utc.localeCompare(b.hour_utc));
    for (const pt of sorted) {
      const dt = new Date(pt.hour_utc);
      const label = `${String(dt.getMonth() + 1).padStart(2, '0')}/${String(dt.getDate()).padStart(2, '0')} ${String(dt.getHours()).padStart(2, '0')}h`;
      const row = byHour.get(pt.hour_utc) ?? {
        label,
        ts: pt.hour_utc,
        treatmentGmv: 0,
        controlGmv: 0,
        treatmentOrders: 0,
        controlOrders: 0,
      };
      if (pt.cohort === 'TREATMENT') {
        row.treatmentGmv += pt.gmv_inr;
        row.treatmentOrders += pt.orders;
      } else {
        row.controlGmv += pt.gmv_inr;
        row.controlOrders += pt.orders;
      }
      byHour.set(pt.hour_utc, row);
    }

    let cumT = 0;
    let cumC = 0;
    return Array.from(byHour.values()).map((r) => {
      cumT += r.treatmentGmv;
      cumC += r.controlGmv;
      return {
        label: r.label,
        cumTreatmentGmv: Math.round(cumT),
        cumControlGmv: Math.round(cumC),
        treatmentOrders: r.treatmentOrders,
        controlOrders: r.controlOrders,
      };
    });
  }, [incrementality]);

  const surgingCount = pins.filter((p) => p.spike_score >= 75).length;
  const activeBoostCount = pins.filter((p) => p.current_state === 'BOOST_ACTIVE').length;
  const cooldownCount = pins.filter((p) => p.current_state === 'COOLDOWN').length;
  const enabledRules = rules.filter((r) => r.is_enabled).length;
  const deliveredHooks = logs.filter((l) => l.delivery_status === 'DELIVERED').length;
  const controlBlocks = logs.filter((l) => l.action === 'SUPPRESSED_CONTROL').length;
  const boostedCamps = campaigns.filter((c) => c.current_multiplier > 1.0).length;

  const topT = pins.find((p) => p.cohort === 'TREATMENT');
  const topC = pins.find((p) => p.cohort === 'CONTROL');

  return (
    <div className="flex flex-col gap-7">
      {/* 1. Geo-Holdout Incrementality & Welch's t-test (Streamlit View 4) */}
      <section className="bg-surface border border-border rounded-[10px] p-6 sm:px-7 sm:py-6">
        <div className="flex flex-wrap items-baseline justify-between gap-4 pb-5 border-b border-border">
          <div>
            <h1 className="text-[22px] font-bold tracking-[-0.02em] text-ink m-0">
              Geo-Holdout Incrementality &amp; iROAS Analyzer
            </h1>
            <p className="text-[13.5px] text-ink-muted mt-1 mb-0">
              50/50 Treatment vs. Control baseline-normalized causal lift validated via pin-level Welch&apos;s t-test.
            </p>
          </div>
          <label className="flex items-center gap-3 text-[13px] font-medium text-ink-secondary">
            <span>Analysis Window</span>
            <input
              type="range"
              min={1}
              max={30}
              step={1}
              value={windowDays}
              onChange={(e) => onChangeWindowDays(Number(e.target.value))}
              aria-label="Analysis Window Days"
              className="w-32"
            />
            <span className="font-mono text-xs font-semibold text-accent min-w-[40px] tabular-nums">
              {windowDays}d
            </span>
          </label>
        </div>

        {/* Live Docker vs Preview Sandbox Transparency Banner */}
        <div className="mt-4 px-4 py-2.5 rounded-[6px] bg-surface-subtle border border-border flex flex-wrap items-center justify-between gap-2 text-xs text-ink-secondary">
          <span>
            <strong className="text-ink">Data Telemetry Source:</strong>{' '}
            {health?.engine_source === 'fastapi_proxy' ? (
              <span className="text-ok font-semibold">
                Live Docker Engine (FastAPI + ClickHouse + Postgres)
              </span>
            ) : (
              <span className="text-warn font-semibold">
                Preview Sandbox Simulation (connect Docker ENGINE_INTERNAL_URL for live ClickHouse GMV &amp; iROAS)
              </span>
            )}
          </span>
          <span className="font-mono text-[11.5px] text-ink-muted">
            Backend: {health?.analytics_backend || 'clickhouse'}
          </span>
        </div>

        {verdict && (
          <div
            className={`mt-5 px-4 py-3.5 rounded-[6px] border ${
              verdict.level === 'ok'
                ? 'bg-ok-tint border-[#bbf7d0]'
                : verdict.level === 'warn'
                ? 'bg-warn-tint border-[#fde68a]'
                : 'bg-surface-subtle border-border'
            }`}
          >
            <div className="text-[13.5px] font-bold text-ink mb-1">{verdict.headline}</div>
            <p className="text-[13px] text-ink-secondary m-0">{verdict.detail}</p>
          </div>
        )}

        {incrementality && (
          <>
            <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-5 gap-5 py-5 border-b border-border">
              <div className="flex flex-col gap-0.5">
                <span className="text-[12.5px] font-medium text-ink-muted">Incremental ROAS</span>
                <span className="font-mono text-[22px] font-semibold text-ink tabular-nums">
                  {incrementality.iroas.toFixed(2)}x
                </span>
                <span className="text-[12px] text-ink-muted">Return per extra ₹1 spend</span>
              </div>
              <div className="flex flex-col gap-0.5">
                <span className="text-[12.5px] font-medium text-ink-muted">Normalized Lift</span>
                <span className="font-mono text-[22px] font-semibold text-ok tabular-nums">
                  {incrementality.lift_pct >= 0 ? '+' : ''}
                  {incrementality.lift_pct.toFixed(2)}%
                </span>
                <span className="text-[12px] text-ink-muted">Treatment vs. Control ratio</span>
              </div>
              <div className="flex flex-col gap-0.5">
                <span className="text-[12.5px] font-medium text-ink-muted">Incremental GMV</span>
                <span className="font-mono text-[22px] font-semibold text-ink tabular-nums">
                  {formatInr(incrementality.incremental_gmv)}
                </span>
                <span className="text-[12px] text-ink-muted">Above organic holdout baseline</span>
              </div>
              <div className="flex flex-col gap-0.5">
                <span className="text-[12.5px] font-medium text-ink-muted">Extra Ad Spend</span>
                <span className="font-mono text-[22px] font-semibold text-ink tabular-nums">
                  {formatInr(incrementality.incremental_ad_spend)}
                </span>
                <span className="text-[12px] text-ink-muted">Incremental boost spend only</span>
              </div>
              <div className="flex flex-col gap-0.5">
                <span className="text-[12.5px] font-medium text-ink-muted">Welch&apos;s t-test</span>
                <span className="font-mono text-[22px] font-semibold text-ink tabular-nums">
                  {incrementality.t_stat !== null ? `t=${incrementality.t_stat.toFixed(2)}` : 'N/A'}
                </span>
                <span className="text-[12px] font-mono text-ink-muted tabular-nums">
                  {incrementality.p_value !== null
                    ? `${incrementality.is_significant ? 'Significant' : 'Not sig.'} (p=${incrementality.p_value.toFixed(4)})`
                    : 'Needs >=2 pins/cohort'}
                </span>
              </div>
            </div>

            {/* Dual Recharts Curves */}
            <div className="grid grid-cols-1 lg:grid-cols-2 gap-6 pt-5">
              <div>
                <h2 className="text-[14.5px] font-bold text-ink mb-2">
                  Cumulative GMV: Treatment vs. Control (INR)
                </h2>
                <div className="h-[260px] border border-border rounded-[6px] p-3 bg-surface">
                  <ResponsiveContainer width="100%" height="100%">
                    <LineChart data={chartSeries} margin={{ top: 6, right: 16, left: 6, bottom: 4 }}>
                      <CartesianGrid strokeDasharray="3 3" stroke="#e3e7ee" />
                      <XAxis dataKey="label" tick={{ fontSize: 10.5, fill: '#64748b' }} minTickGap={24} />
                      <YAxis
                        width={68}
                        tick={{ fontSize: 10.5, fill: '#64748b' }}
                        tickFormatter={(v: number) => `₹${(v / 1_000_000).toFixed(1)}M`}
                      />
                      <Tooltip
                        formatter={(val: unknown) => [formatInr(Number(val)), '']}
                        contentStyle={{ fontSize: 12, borderRadius: 6, borderColor: '#e3e7ee' }}
                      />
                      <Legend wrapperStyle={{ fontSize: 12 }} />
                      <Line
                        type="monotone"
                        dataKey="cumTreatmentGmv"
                        name="Treatment (Boosted)"
                        stroke="#0f4c81"
                        strokeWidth={2.5}
                        dot={false}
                        isAnimationActive={false}
                      />
                      <Line
                        type="monotone"
                        dataKey="cumControlGmv"
                        name="Control (Holdout)"
                        stroke="#64748b"
                        strokeWidth={2}
                        strokeDasharray="4 3"
                        dot={false}
                        isAnimationActive={false}
                      />
                    </LineChart>
                  </ResponsiveContainer>
                </div>
              </div>

              <div>
                <h2 className="text-[14.5px] font-bold text-ink mb-2">Hourly Orders by Holdout Cohort</h2>
                <div className="h-[260px] border border-border rounded-[6px] p-3 bg-surface">
                  <ResponsiveContainer width="100%" height="100%">
                    <LineChart data={chartSeries} margin={{ top: 6, right: 16, left: 6, bottom: 4 }}>
                      <CartesianGrid strokeDasharray="3 3" stroke="#e3e7ee" />
                      <XAxis dataKey="label" tick={{ fontSize: 10.5, fill: '#64748b' }} minTickGap={24} />
                      <YAxis tick={{ fontSize: 10.5, fill: '#64748b' }} />
                      <Tooltip contentStyle={{ fontSize: 12, borderRadius: 6, borderColor: '#e3e7ee' }} />
                      <Legend wrapperStyle={{ fontSize: 12 }} />
                      <Line
                        type="monotone"
                        dataKey="treatmentOrders"
                        name="Treatment Orders"
                        stroke="#0f4c81"
                        strokeWidth={2.2}
                        dot={false}
                        isAnimationActive={false}
                      />
                      <Line
                        type="monotone"
                        dataKey="controlOrders"
                        name="Control Orders"
                        stroke="#64748b"
                        strokeWidth={2}
                        dot={false}
                        isAnimationActive={false}
                      />
                    </LineChart>
                  </ResponsiveContainer>
                </div>
              </div>
            </div>

            {/* Per-City Breakdown Table */}
            {(incrementality.by_city ?? []).length > 0 && (
              <div className="pt-6">
                <h2 className="text-[14.5px] font-bold text-ink mb-2.5">Per-City Geo-Holdout Breakdown</h2>
                <div className="overflow-x-auto border border-border rounded-[6px]">
                  <table className="w-full border-collapse text-[13px] bg-surface">
                    <thead>
                      <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                        <th className="py-2.5 px-3 text-left">City</th>
                        <th className="py-2.5 px-3 text-right">Treatment GMV</th>
                        <th className="py-2.5 px-3 text-right">Control GMV</th>
                        <th className="py-2.5 px-3 text-right">Incremental GMV</th>
                        <th className="py-2.5 px-3 text-right">Extra Spend</th>
                        <th className="py-2.5 px-3 text-right">iROAS</th>
                        <th className="py-2.5 px-3 text-right">Lift %</th>
                        <th className="py-2.5 px-3 text-right">Welch p-value</th>
                      </tr>
                    </thead>
                    <tbody>
                      {incrementality.by_city.map((row) => (
                        <tr key={row.city_id} className="border-b border-border last:border-b-0 hover:bg-[#fafbfd]">
                          <td className="py-2.5 px-3 font-mono font-semibold text-ink">{row.city_id}</td>
                          <td className="py-2.5 px-3 text-right font-mono text-[12.5px] tabular-nums">
                            {formatInr(row.treatment_gmv)}
                          </td>
                          <td className="py-2.5 px-3 text-right font-mono text-[12.5px] tabular-nums">
                            {formatInr(row.control_gmv)}
                          </td>
                          <td className="py-2.5 px-3 text-right font-mono text-[12.5px] font-semibold text-ok tabular-nums">
                            {formatInr(row.incremental_gmv)}
                          </td>
                          <td className="py-2.5 px-3 text-right font-mono text-[12.5px] tabular-nums">
                            {formatInr(row.incremental_ad_spend)}
                          </td>
                          <td className="py-2.5 px-3 text-right font-mono text-[12.5px] font-semibold tabular-nums">
                            {row.iroas.toFixed(2)}x
                          </td>
                          <td className="py-2.5 px-3 text-right font-mono text-[12.5px] tabular-nums">
                            {row.lift_pct >= 0 ? '+' : ''}
                            {row.lift_pct.toFixed(2)}%
                          </td>
                          <td className="py-2.5 px-3 text-right font-mono text-xs tabular-nums">
                            {row.p_value !== null ? row.p_value.toFixed(5) : '—'}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            )}
            {/* Forecast vs. Actual Net Profit Ledger */}
            {(incrementality.forecast_vs_actual ?? []).length > 0 && (
              <div className="pt-6">
                <div className="flex flex-wrap items-baseline justify-between gap-2 mb-2.5">
                  <h2 className="text-[14.5px] font-bold text-ink m-0">
                    Forecast Accuracy Ledger: Predicted vs. Actual Net Profit
                  </h2>
                  <span className="text-xs text-ink-muted">
                    Daily audit of model profit predictions against actual holdout-verified results
                  </span>
                </div>
                <div className="overflow-x-auto border border-border rounded-[6px]">
                  <table className="w-full border-collapse text-[13px] bg-surface">
                    <thead>
                      <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                        <th className="py-2.5 px-3 text-left">Date (IST)</th>
                        <th className="py-2.5 px-3 text-right">Ad Spend</th>
                        <th className="py-2.5 px-3 text-right">Predicted Net Profit</th>
                        <th className="py-2.5 px-3 text-right">Actual Net Profit</th>
                        <th className="py-2.5 px-3 text-right">Variance</th>
                        <th className="py-2.5 px-3 text-right">Accuracy</th>
                      </tr>
                    </thead>
                    <tbody>
                      {(incrementality.forecast_vs_actual ?? []).map((row) => {
                        const diff = row.actual_net_profit_inr - row.predicted_net_profit_inr;
                        return (
                          <tr key={row.date_ist} className="border-b border-border last:border-b-0 hover:bg-[#fafbfd]">
                            <td className="py-2.5 px-3 font-mono text-xs text-ink">{row.date_ist}</td>
                            <td className="py-2.5 px-3 text-right font-mono text-[12.5px] tabular-nums">
                              {formatInr(row.ad_spend_inr)}
                            </td>
                            <td className="py-2.5 px-3 text-right font-mono text-[12.5px] tabular-nums">
                              {formatInr(row.predicted_net_profit_inr)}
                            </td>
                            <td className="py-2.5 px-3 text-right font-mono text-[12.5px] font-semibold text-ok tabular-nums">
                              {formatInr(row.actual_net_profit_inr)}
                            </td>
                            <td
                              className={`py-2.5 px-3 text-right font-mono text-[12.5px] tabular-nums ${
                                diff >= 0 ? 'text-ok' : 'text-warn'
                              }`}
                            >
                              {diff >= 0 ? '+' : ''}
                              {formatInr(diff)}
                            </td>
                            <td className="py-2.5 px-3 text-right font-mono text-[12.5px] font-semibold tabular-nums">
                              {row.accuracy_pct.toFixed(1)}%
                            </td>
                          </tr>
                        );
                      })}
                    </tbody>
                  </table>
                </div>
              </div>
            )}
          </>
        )}
      </section>

      {/* 2. Holdout Integrity & Optional Technical System Health */}
      <section className="bg-surface border border-border rounded-[10px] p-6 sm:px-7 sm:py-6">
        <div className="flex flex-wrap items-center justify-between gap-4 mb-4">
          <div>
            <h2 className="text-[18px] font-bold tracking-[-0.02em] text-ink m-0">
              Holdout Proof &amp; Automation Summary
            </h2>
            <p className="text-[13px] text-ink-muted mt-1 mb-0">
              Live comparison of boosted Treatment zones vs. protected Control zones proving zero ad leakage.
            </p>
          </div>
          <button
            type="button"
            aria-expanded={showTechHealth}
            onClick={() => setShowTechHealth((v) => !v)}
            className="px-3.5 py-1.5 text-[12.5px] font-medium text-ink-secondary bg-surface border border-border-strong hover:bg-surface-subtle hover:text-ink rounded-[6px] whitespace-nowrap shrink-0 cursor-pointer"
          >
            {showTechHealth
              ? 'Hide Technical Diagnostics'
              : `Technical System Health (${health?.overall_status === 'healthy' ? 'All Services Operational' : 'Inspect'})`}
          </button>
        </div>

        <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4 pb-5 border-b border-border">
          <div className="bg-surface-subtle rounded-[6px] p-4">
            <div className="text-xs font-semibold text-ink-muted mb-1">01. Live Weather &amp; Orders</div>
            <div className="font-mono text-sm font-semibold text-ink tabular-nums">
              {pins.length} zones tracked live
            </div>
            <p className="text-xs text-ink-muted mt-1.5 mb-0">
              Demand forecasts refreshed {health?.latest_score_age_sec ?? 0}s ago.
            </p>
          </div>
          <div className="bg-surface-subtle rounded-[6px] p-4">
            <div className="text-xs font-semibold text-ink-muted mb-1">02. Active Demand Spikes</div>
            <div className="font-mono text-sm font-semibold text-ink tabular-nums">
              {surgingCount} surging zones (&gt;=75)
            </div>
            <p className="text-xs text-ink-muted mt-1.5 mb-0">
              Top demand zone: {pins[0] ? `${pins[0].zone_name} (${pins[0].spike_score.toFixed(1)})` : '—'}.
            </p>
          </div>
          <div className="bg-surface-subtle rounded-[6px] p-4">
            <div className="text-xs font-semibold text-ink-muted mb-1">03. Guardrails &amp; Holdout Lock</div>
            <div className="font-mono text-sm font-semibold text-ink tabular-nums">
              {enabledRules} active rules · {activeBoostCount} boosted
            </div>
            <p className="text-xs text-ink-muted mt-1.5 mb-0">
              {controlBlocks} Control-zone blocks enforced · {cooldownCount} cooling down.
            </p>
          </div>
          <div className="bg-surface-subtle rounded-[6px] p-4">
            <div className="text-xs font-semibold text-ink-muted mb-1">04. Verified Ad Dispatches</div>
            <div className="font-mono text-sm font-semibold text-ink tabular-nums">
              {deliveredHooks} signed updates · {boostedCamps} ad sets
            </div>
            <p className="text-xs text-ink-muted mt-1.5 mb-0">
              Verified {windowDays}d iROAS: {incrementality ? `${incrementality.iroas.toFixed(2)}x` : '—'}.
            </p>
          </div>
        </div>

        {/* Treatment vs Control Side-by-Side */}
        {topT && topC && (
          <div className="pt-5">
            <h3 className="text-[14.5px] font-bold text-ink mb-2.5">
              Treatment vs. Control Side-by-Side Comparison
            </h3>
            <div className="overflow-x-auto border border-border rounded-[6px]">
              <table className="w-full border-collapse text-[13px] bg-surface">
                <thead>
                  <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                    <th className="py-2.5 px-3 text-left">Metric</th>
                    <th className="py-2.5 px-3 text-left">Top Treatment Zone</th>
                    <th className="py-2.5 px-3 text-left">Top Control Holdout Zone</th>
                  </tr>
                </thead>
                <tbody>
                  {[
                    ['Zone & Pin', `${topT.zone_name} (${topT.pin_code})`, `${topC.zone_name} (${topC.pin_code})`],
                    ['Weather Trigger', `${topT.primary_driver}`, `${topC.primary_driver}`],
                    [
                      'Demand Spike Score',
                      `${topT.spike_score.toFixed(1)} (+${topT.exogenous_lift_pct.toFixed(1)}%)`,
                      `${topC.spike_score.toFixed(1)} (+${topC.exogenous_lift_pct.toFixed(1)}%)`,
                    ],
                    [
                      'Campaign Action',
                      `${humanizeCode(topT.current_state)} (${topT.active_multiplier.toFixed(2)}x budget)`,
                      'Held at 1.00x (Protected Control Baseline)',
                    ],
                    [
                      'Promoted Theme',
                      topT.active_sku_theme ? humanizeCode(topT.active_sku_theme) : 'Default Assortment',
                      'Default Assortment (Unchanged)',
                    ],
                  ].map(([m, tVal, cVal]) => (
                    <tr key={m} className="border-b border-border last:border-b-0">
                      <td className="py-2.5 px-3 font-semibold text-ink">{m}</td>
                      <td className="py-2.5 px-3 text-ink-secondary">{tVal}</td>
                      <td className="py-2.5 px-3 text-ink-secondary">{cVal}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        )}

        {/* Collapsible Engineering Diagnostics */}
        {showTechHealth && health && (
          <div className="pt-5 mt-5 border-t border-border">
            <h3 className="text-[14px] font-bold text-ink mb-2.5">
              Technical Infrastructure Diagnostics ({health.overall_status.toUpperCase()})
            </h3>
            <div className="overflow-x-auto border border-border rounded-[6px]">
              <table className="w-full border-collapse text-[13px] bg-surface">
                <thead>
                  <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                    <th className="py-2.5 px-3 text-left">Service</th>
                    <th className="py-2.5 px-3 text-left">Status</th>
                    <th className="py-2.5 px-3 text-left">Role</th>
                  </tr>
                </thead>
                <tbody>
                  {Object.entries(health.services).map(([svc, info]) => (
                    <tr key={svc} className="border-b border-border last:border-b-0">
                      <td className="py-2.5 px-3 font-mono text-xs font-semibold text-ink uppercase">
                        {svc}
                        {info.latency_ms !== undefined && (
                          <div className="text-[11px] font-normal text-ink-muted">{info.latency_ms}ms</div>
                        )}
                      </td>
                      <td className="py-2.5 px-3">
                        <StatusText value={info.status} />
                      </td>
                      <td className="py-2.5 px-3 text-xs text-ink-secondary">
                        {SERVICE_DESCRIPTIONS[svc] || 'Core telemetry service.'}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        )}
      </section>
    </div>
  );
};
