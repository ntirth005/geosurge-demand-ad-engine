import React, { useEffect, useState } from 'react';
import { humanizeCode, type PortfolioRollupSummary } from '../lib/geosurgeLogic.ts';
import type {
  DataSourceStatusRow,
  LaunchedCampaign,
  PinAssortmentResponse,
  PinHeatmapRow,
  SevenPillarImpactResponse,
} from '../lib/types.ts';
import { ExecutiveRollupBar } from './ExecutiveRollupBar.tsx';
import { SellerImpactSimulator } from './SellerImpactSimulator.tsx';
import { SellerOpsAlertCenter } from './SellerOpsAlertCenter.tsx';
import { SignalImpactWorkspace } from './SignalImpactWorkspace.tsx';
import { StatusText } from './StatusText.tsx';

interface StrategicBriefViewProps {
  detail: PinAssortmentResponse | null;
  sources: DataSourceStatusRow[];
  rollup: PortfolioRollupSummary;
  pinOpsRow: PinHeatmapRow | null;
  launchedCampaign: LaunchedCampaign | null;
  launching: boolean;
  simulating: boolean;
  sevenPillar: SevenPillarImpactResponse | null;
  sevenPillarLoading: boolean;
  refreshingSignals: boolean;
  injectingPresetId: string | null;
  onSelectPin: (pinCode: string) => void;
  onOpenApprovals: () => void;
  onLaunchOrPause: (action: 'LAUNCH' | 'PAUSE', variant: 'A' | 'B') => Promise<void>;
  onRefreshLiveSignals: () => Promise<void>;
  onInjectSignalPreset: (presetId: string) => Promise<void>;
  onResetSignalPresets: () => Promise<void>;
  onSimulate: (payload: {
    pin_code: string;
    reset?: boolean;
    precip_mm?: number;
    apparent_temp_c?: number;
    us_aqi?: number;
    force_oos_category?: string;
  }) => Promise<void>;
}

const CHANNEL_COLORS = ['#0f4c81', '#2563eb', '#15803d', '#d97706'];

// Only the 4 real external signals drive live section ranking
const REAL_FACTOR_COLORS: [
  keyof PinAssortmentResponse['recommendations'][number]['factor_breakdown'],
  string,
  string
][] = [
  ['weather_aqi', '#2563eb', 'Weather & AQI'],
  ['nearby_events_pois', '#db2777', 'Events, Holidays & POIs'],
  ['sports_schedule', '#d97706', 'Sports Schedule'],
  ['road_traffic', '#dc2626', 'Road Traffic'],
];

const REAL_SOURCE_IDS = new Set([
  'weather_aqi',
  'sports_schedule',
  'road_traffic',
  'nearby_events_pois',
  'forward_weather_calendar',
]);

function formatWeatherSource(src: string | undefined): string {
  if (!src) return 'Live External Signals';
  if (src.includes('docker')) return 'Docker Open-Meteo Live';
  if (src.includes('open-meteo')) return 'Open-Meteo Live API';
  if (src.includes('override')) return 'Manual Weather Override';
  return 'City Weather Fallback';
}

export const StrategicBriefView: React.FC<StrategicBriefViewProps> = ({
  detail,
  sources,
  rollup,
  pinOpsRow,
  launchedCampaign,
  launching,
  simulating,
  sevenPillar,
  sevenPillarLoading,
  refreshingSignals,
  injectingPresetId,
  onSelectPin,
  onOpenApprovals,
  onLaunchOrPause,
  onRefreshLiveSignals,
  onInjectSignalPreset,
  onResetSignalPresets,
  onSimulate,
}) => {
  const [horizon, setHorizon] = useState<'now_48h' | 'week_1' | 'month_1'>('now_48h');
  const [activeTab, setActiveTab] = useState<'matrix' | 'sources'>('matrix');

  const [simRain, setSimRain] = useState<number>(14.5);
  const [simTemp, setSimTemp] = useState<number>(29.0);
  const [simAqi, setSimAqi] = useState<number>(78);

  useEffect(() => {
    if (!detail) return;
    const w = detail.signals?.weather_aqi;
    if (w) {
      setSimRain(Number(w.precip_mm ?? 0));
      setSimTemp(Number(w.apparent_temp_c ?? 28));
      setSimAqi(Number(w.us_aqi ?? 80));
    }
  }, [detail]);

  if (!detail || !detail.strategic_plan) {
    return (
      <section className="bg-surface border border-border rounded-[10px] p-7">
        <div className="h-5 w-48 bg-surface-subtle rounded mb-3" />
        <div className="h-8 w-2/3 bg-surface-subtle rounded mb-3" />
        <div className="h-4 w-full bg-surface-subtle rounded" />
      </section>
    );
  }

  const plan = detail.strategic_plan;
  const brief = plan.ad_brief;
  const recs = detail.recommendations ?? [];
  const sig = detail.signals;
  const weatherSig = sig?.weather_aqi;

  const isControl = brief.cohort === 'CONTROL' || brief.verdict === 'HOLD_CONTROL_COHORT';
  const realScore = Number(brief.real_signal_score ?? brief.composite_score ?? 0);
  const liftPct = Number(brief.expected_demand_lift_pct ?? 0);
  const budgetMult = Number(brief.recommended_budget_multiplier ?? 1.0);
  const shiftPct = Number(brief.budget_shift_pct ?? 0);
  const stockBufferPct = Number(brief.stock_buffer_pct ?? 0);

  const primaryRec = recs.find((r) => r.sku_category === brief.primary_category) ?? recs[0];
  const fb = primaryRec?.factor_breakdown;

  const verdictTone =
    brief.verdict === 'LAUNCH_NOW'
      ? 'text-ok'
      : brief.verdict === 'RESTOCK_FIRST'
      ? 'text-warn'
      : 'text-danger';

  const forwardHorizon = horizon === 'week_1' ? plan.horizons.week_1 : plan.horizons.month_1;

  const opsConstrained = pinOpsRow
    ? pinOpsRow.is_store_unserviceable ||
      pinOpsRow.live_capacity_utilization_pct >= 85 ||
      pinOpsRow.live_rider_eta_min > 35
    : false;

  const weatherSourceLabel = formatWeatherSource(weatherSig?.data_source);
  const liveSources = sources.filter((s) => REAL_SOURCE_IDS.has(s.factor_id));
  const sandboxSources = sources.filter((s) => !REAL_SOURCE_IDS.has(s.factor_id));

  const avgForwardMult =
    forwardHorizon.items?.length > 0
      ? forwardHorizon.items.reduce((acc, it) => acc + Number(it.budget_multiplier || 1.0), 0) /
        forwardHorizon.items.length
      : 1.0;

  return (
    <div className="flex flex-col gap-7">
      {/* 0. 30-Pin Morning Real-Signal Portfolio Rollup */}
      <ExecutiveRollupBar
        rollup={rollup}
        selectedPinCode={detail.pin_code}
        onSelectPin={onSelectPin}
        onOpenApprovals={onOpenApprovals}
      />

      {/* 1. Focal Anchor: 100% Real-Signal Section Decision Brief */}
      <section
        id="brief"
        aria-label="Live Section Demand Decision Brief"
        className="scroll-mt-20 bg-surface border border-border rounded-[10px] p-6 sm:px-7 sm:py-6"
      >
        <div className="flex flex-wrap items-start justify-between gap-5 pb-5 border-b border-border">
          <div className="min-w-0 flex-1">
            <div className="flex flex-wrap items-center gap-2 text-[13px] font-semibold text-ink-muted mb-1.5">
              <span>Live Section Recommendation</span>
              <span aria-hidden="true">·</span>
              <span className={`font-bold ${verdictTone}`}>
                {launchedCampaign?.status === 'LIVE' ? 'Live Now' : brief.verdict_label}
              </span>
              <span aria-hidden="true">·</span>
              <span className="font-mono text-xs tabular-nums">
                {brief.flight_window_hours}h Window · Driven 100% by Real External Signals ({weatherSourceLabel})
              </span>
            </div>

            <h1 className="text-[26px] font-bold tracking-[-0.025em] leading-[1.2] text-ink mb-2 [text-wrap:balance]">
              Boost {humanizeCode(brief.primary_category)} — {detail.zone_name} ({detail.pin_code})
            </h1>

            <p className="text-[14.5px] text-ink-secondary max-w-[78ch] m-0">
              {brief.section_why_now || brief.why_now}
            </p>

            {/* Real Signal Provenance & Fulfillment Strip */}
            <div className="flex flex-wrap items-center gap-x-3 gap-y-1 mt-3 text-[12.5px] text-ink-muted">
              <span>
                <strong className="text-ink-secondary">Dark-Store Fulfillment:</strong>{' '}
                {pinOpsRow ? (
                  <span className={opsConstrained ? 'text-danger font-semibold' : 'text-ok font-semibold'}>
                    {opsConstrained ? 'Overloaded — Protect SLA' : 'Serviceable'}
                  </span>
                ) : (
                  <span className="text-ok font-semibold">Serviceable</span>
                )}{' '}
                {pinOpsRow && (
                  <span className="font-mono text-xs tabular-nums">
                    ({pinOpsRow.live_capacity_utilization_pct.toFixed(0)}% load · {pinOpsRow.live_rider_eta_min} min ETA)
                  </span>
                )}
              </span>
              <span aria-hidden="true">·</span>
              <span>
                <strong className="text-ink-secondary">Active Real Feeds:</strong>{' '}
                <span>{(brief.signal_provenance ?? ['Open-Meteo Weather', '2026 Events Calendar']).join(' + ')}</span>
              </span>
            </div>
          </div>

          {/* Right: Real External Trigger Summary Card (Zero Fake Product Combos or Prices) */}
          <div className="w-full sm:w-auto sm:min-w-[310px] sm:max-w-[420px] bg-surface-subtle rounded-[6px] px-4 py-3.5 flex flex-col gap-1.5">
            <div className="flex items-center justify-between text-xs font-semibold text-ink-muted">
              <span>Live External Triggers</span>
              <span className="font-mono text-[11px] text-ok">{weatherSourceLabel}</span>
            </div>
            <div className="font-mono text-[13.5px] font-semibold text-ink tabular-nums">
              {weatherSig?.precip_mm ?? 0} mm/hr rain · {weatherSig?.apparent_temp_c ?? 28}°C · AQI{' '}
              {weatherSig?.us_aqi ?? 75}
            </div>
            <div className="text-[12.5px] text-ink-secondary">
              Traffic: <strong className="text-ink">{humanizeCode(sig?.road_traffic?.traffic_level)}</strong> (+
              {sig?.road_traffic?.estimated_rider_delay_min ?? 0} min rider delay)
            </div>
            {brief.runner_up && (
              <div className="text-[12px] text-ink-muted pt-1 border-t border-border">
                Runner-Up Section:{' '}
                <strong className="text-ink-secondary">{humanizeCode(brief.runner_up.sku_category)}</strong> (
                {(brief.runner_up.real_signal_score ?? brief.runner_up.composite_score).toFixed(1)}/100 · +
                {(brief.runner_up.expected_demand_lift_pct ?? 0).toFixed(0)}% lift)
              </div>
            )}
          </div>
        </div>

        {/* 4-Column Honest Real-Signal KPI Strip */}
        <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-5 py-5 border-b border-border">
          <div className="flex flex-col gap-0.5">
            <span className="text-[12.5px] font-medium text-ink-muted">Real Signal Score</span>
            <span className="font-mono text-[22px] font-semibold tracking-[-0.02em] text-ink tabular-nums">
              {realScore.toFixed(1)} / 100
            </span>
            <span className="text-[12px] text-ink-muted">
              Ranked strictly on live weather, events, sports &amp; traffic
            </span>
          </div>

          <div className="flex flex-col gap-0.5">
            <span className="text-[12.5px] font-medium text-ink-muted">Est. Section Demand Lift</span>
            <span className="font-mono text-[22px] font-semibold tracking-[-0.02em] text-ok tabular-nums">
              +{liftPct.toFixed(1)}%
            </span>
            <span className="text-[12px] text-ink-muted">
              Predicted demand surge vs. normal daypart baseline
            </span>
          </div>

          <div className="flex flex-col gap-0.5">
            <span className="text-[12.5px] font-medium text-ink-muted">Recommended Budget Shift</span>
            <span className="font-mono text-[22px] font-semibold tracking-[-0.02em] text-ink tabular-nums">
              {isControl ? '1.00x (Locked)' : `${budgetMult.toFixed(2)}x`}
            </span>
            <span className="text-[12px] text-ink-muted font-mono tabular-nums">
              {isControl
                ? 'Control holdout · 0% paid reallocation'
                : shiftPct > 0
                ? `+${shiftPct}% share shifted (0% net new spend)`
                : 'Maintain baseline section allocation'}
            </span>
          </div>

          <div className="flex flex-col gap-0.5">
            <span className="text-[12.5px] font-medium text-ink-muted">Stock Buffer Guidance</span>
            <span className="font-mono text-[22px] font-semibold tracking-[-0.02em] text-ink tabular-nums">
              +{stockBufferPct}%
            </span>
            <span className="text-[12px] text-ink-muted">
              Apply to your top-moving SKUs in {humanizeCode(brief.primary_category)}
            </span>
          </div>
        </div>

        {/* Transparent 1-Line Real Signal Attribution Strip */}
        {fb && (
          <div className="py-3 px-4 mt-4 rounded-[6px] bg-surface-subtle flex flex-wrap items-center justify-between gap-2 text-xs font-mono tabular-nums text-ink-secondary">
            <span>
              <strong className="text-ink font-sans font-semibold">Why This Section Won (Real Signal Points):</strong>{' '}
              Weather/AQI <strong className="text-ink">+{fb.weather_aqi.toFixed(1)}</strong> · Events/Calendar{' '}
              <strong className="text-ink">+{fb.nearby_events_pois.toFixed(1)}</strong> · Sports{' '}
              <strong className="text-ink">+{fb.sports_schedule.toFixed(1)}</strong> · Traffic{' '}
              <strong className="text-ink">+{fb.road_traffic.toFixed(1)}</strong>{' '}
              <span className="text-ink-muted">(0 pts from synthetic POS/WMS/clickstream)</span>
            </span>
            <div className="flex items-center gap-3 font-sans">
              <a href="#signal-impact" className="font-semibold text-accent no-underline hover:underline">
                7-Pillar Impact &amp; Stream ↓
              </a>
              <a href="#seller-alerts" className="font-semibold text-ink-secondary no-underline hover:text-ink hover:underline">
                Team Alerts &amp; Launch ↓
              </a>
              <a href="#sales-impact-simulator" className="font-semibold text-ink-secondary no-underline hover:text-ink hover:underline">
                Estimate Sales Impact ↓
              </a>
            </div>
          </div>
        )}

        {/* 2-Column Execution Split: Pure % Channel Mix + Pure % Section Reallocation */}
        <div className="grid grid-cols-1 lg:grid-cols-[1.15fr_1fr] gap-8 pt-5">
          <div>
            <h2 className="text-[14.5px] font-bold text-ink mb-2.5">Recommended Channel Mix (%)</h2>
            <div
              className="h-2.5 rounded-[5px] bg-surface-subtle flex overflow-hidden mb-3.5"
              aria-label="Channel share proportions"
            >
              {(brief.channel_mix ?? []).map((c, idx) => (
                <div
                  key={c.channel}
                  style={{ width: `${c.share_pct}%`, backgroundColor: CHANNEL_COLORS[idx % CHANNEL_COLORS.length] }}
                  title={`${c.channel}: ${c.share_pct}%`}
                />
              ))}
            </div>
            <div className="overflow-x-auto border border-border rounded-[6px]">
              <table className="w-full border-collapse text-[13px] bg-surface">
                <thead>
                  <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                    <th className="py-2.5 px-3 text-left whitespace-nowrap">Channel</th>
                    <th className="py-2.5 px-3 text-right whitespace-nowrap">Budget Share</th>
                    <th className="py-2.5 px-3 text-left whitespace-nowrap">Execution Tactic</th>
                  </tr>
                </thead>
                <tbody>
                  {(brief.channel_mix ?? []).map((c) => (
                    <tr key={c.channel} className="border-b border-border last:border-b-0 hover:bg-[#fafbfd]">
                      <td className="py-2.5 px-3 font-semibold text-ink">{c.channel}</td>
                      <td className="py-2.5 px-3 text-right font-mono text-[12.5px] font-semibold tabular-nums">
                        {c.share_pct.toFixed(1)}%
                      </td>
                      <td className="py-2.5 px-3 text-ink-secondary">{c.tactic}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>

          <div>
            <h2 className="text-[14.5px] font-bold text-ink mb-2.5">
              Zero-Sum Section Reallocation (%) &amp; Guardrails
            </h2>
            <ul className="list-none m-0 p-0 flex flex-col gap-2.5">
              {!isControl && shiftPct > 0 && (
                <li className="pb-2.5 border-b border-border text-[13px] text-ink-secondary">
                  <strong className="text-ink">Budget Neutral Shift:</strong> Move{' '}
                  <strong className="font-mono text-ink">+{shiftPct}%</strong> daily media share into{' '}
                  <strong className="text-ink">{humanizeCode(brief.primary_category)}</strong> ({budgetMult.toFixed(2)}x)
                  by trimming the lowest real-signal sections below — 0% extra total ad budget required.
                </li>
              )}
              {(brief.reallocation_pct_sources ?? []).map((src, i) => (
                <li
                  key={`rp-${src.sku_category}-${i}`}
                  className="pb-2.5 border-b border-border last:border-b-0 last:pb-0 text-[13px] text-ink-secondary"
                >
                  <strong className="text-ink">{humanizeCode(src.action)}:</strong> {humanizeCode(src.sku_category)}{' '}
                  {src.shift_pct > 0 ? (
                    <span className="font-mono font-semibold text-ink">(-{src.shift_pct}% share)</span>
                  ) : (
                    '(hold organic)'
                  )}{' '}
                  — {src.reason}.
                </li>
              ))}
              {brief.runner_up && (
                <li className="pb-2.5 border-b border-border last:border-b-0 last:pb-0 text-[13px] text-ink-secondary">
                  <strong className="text-ink">Runner-Up Section:</strong>{' '}
                  {humanizeCode(brief.runner_up.sku_category)} (Signal Score{' '}
                  {(brief.runner_up.real_signal_score ?? brief.runner_up.composite_score).toFixed(1)}/100 · +
                  {(brief.runner_up.expected_demand_lift_pct ?? 0).toFixed(0)}% lift) — {brief.runner_up.role}.
                </li>
              )}
              {(brief.suppressed_decisions ?? []).slice(0, 2).map((sup, i) => (
                <li
                  key={`sup-${sup.sku_category}-${i}`}
                  className="pb-2.5 border-b border-border last:border-b-0 last:pb-0 text-[13px] text-ink-secondary"
                >
                  <strong className="text-ink">Guardrail ({humanizeCode(sup.guardrail)}):</strong>{' '}
                  {humanizeCode(sup.sku_category)} — {sup.detail}.
                </li>
              ))}
            </ul>
          </div>
        </div>
      </section>

      {/* 1.25 Real-Time 7-Pillar Signal Impact, Conclusion Diff & 11-Connector Stream Inspector */}
      <SignalImpactWorkspace
        data={sevenPillar}
        loading={sevenPillarLoading}
        refreshing={refreshingSignals}
        injectingPresetId={injectingPresetId}
        onRefreshLive={onRefreshLiveSignals}
        onInjectPreset={onInjectSignalPreset}
        onResetSignals={onResetSignalPresets}
      />

      {/* 1.5 Live Seller & Ops Notification Center + Approve & Launch */}
      <SellerOpsAlertCenter
        detail={detail}
        rollup={rollup}
        pinOpsRow={pinOpsRow}
        launchedCampaign={launchedCampaign}
        onLaunchOrPause={onLaunchOrPause}
        onOpenApprovals={onOpenApprovals}
        launching={launching}
      />

      {/* 1.75 Optional Seller Sales Impact Calculator & Synthetic Sandbox (Collapsed by Default) */}
      <SellerImpactSimulator detail={detail} rollup={rollup} />

      {/* 2. Three-Horizon Real-Calendar Strategic Roadmap */}
      <section
        id="roadmap"
        aria-label="Three-Horizon Strategic Roadmap"
        className="scroll-mt-20 bg-surface border border-border rounded-[10px] p-6 sm:px-7 sm:py-6"
      >
        <div className="flex flex-wrap items-baseline justify-between gap-3 mb-4">
          <div>
            <h2 className="text-[19px] font-bold tracking-[-0.02em] text-ink m-0">
              Strategic Forecast &amp; 30-Day Catalyst Roadmap
            </h2>
            <p className="text-[13.5px] text-ink-muted mt-1 mb-0">
              Plan section budget multipliers and stock buffer percentages from today out to 30 days ahead using real holidays, payday cycles, and weather forecasts.
            </p>
          </div>
          <div className="inline-flex flex-wrap gap-1 p-1 bg-surface-subtle rounded-[8px]" role="tablist" aria-label="Planning Horizon">
            {(
              [
                ['now_48h', 'Now · 0–48h'],
                ['week_1', '1 Week Ahead · T+3–7d'],
                ['month_1', '1 Month Ahead · T+8–30d'],
              ] as const
            ).map(([key, label]) => (
              <button
                key={key}
                type="button"
                role="tab"
                aria-selected={horizon === key}
                onClick={() => setHorizon(key)}
                className={`px-3.5 py-1.5 text-[13px] font-semibold rounded-[6px] whitespace-nowrap shrink-0 transition-colors cursor-pointer ${
                  horizon === key
                    ? 'bg-surface text-accent shadow-xs'
                    : 'bg-transparent text-ink-secondary hover:text-ink'
                }`}
              >
                {label}
              </button>
            ))}
          </div>
        </div>

        {horizon === 'now_48h' ? (
          <div>
            <div className="flex flex-wrap items-center justify-between gap-4 px-4 py-3.5 bg-surface-subtle rounded-[6px] mb-4">
              <p className="m-0 text-[13.5px] text-ink-secondary max-w-[72ch]">
                Capture live demand lift (+{liftPct.toFixed(0)}%) on {humanizeCode(brief.primary_category)} in{' '}
                {detail.zone_name} using zero-sum section budget reallocation.
              </p>
              <div className="flex flex-wrap gap-5 font-mono text-[13px] text-ink tabular-nums">
                <span>
                  Target Shift: <strong>{isControl ? '1.00x (Holdout)' : `${budgetMult.toFixed(2)}x`}</strong>
                </span>
                <span>
                  Stock Buffer: <strong>+{stockBufferPct}%</strong>
                </span>
              </div>
            </div>
            <div className="overflow-x-auto border border-border rounded-[6px]">
              <table className="w-full border-collapse text-[13px] bg-surface">
                <thead>
                  <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                    <th className="py-2.5 px-3 text-left">Immediate Tactical Action (0–48h)</th>
                    <th className="py-2.5 px-3 text-left">Status</th>
                  </tr>
                </thead>
                <tbody>
                  {[
                    isControl
                      ? `Keep ${detail.zone_name} (${detail.pin_code}) locked at 1.00x baseline to preserve uncontaminated geo-holdout lift proof.`
                      : `Shift +${shiftPct}% daily ad share into ${humanizeCode(brief.primary_category)} (${budgetMult.toFixed(2)}x multiplier) for the next ${brief.flight_window_hours}h window.`,
                    `Stage a +${stockBufferPct}% safety buffer on your fastest-moving SKUs in ${humanizeCode(brief.primary_category)}.`,
                    `Monitor dark-store utilization (<85% cap) and rider ETA (<=35 min cap) automatically via hysteresis guardrails.`,
                  ].map((act, idx) => (
                    <tr key={idx} className="border-b border-border last:border-b-0 hover:bg-[#fafbfd]">
                      <td className="py-2.5 px-3 text-ink-secondary">{act}</td>
                      <td className="py-2.5 px-3">
                        {idx === 0 ? (
                          <StatusText value={brief.verdict} label={brief.verdict_label} />
                        ) : (
                          <span className="font-mono text-xs font-semibold text-accent">Active Guardrail</span>
                        )}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        ) : (
          <div>
            <div className="flex flex-wrap items-center justify-between gap-4 px-4 py-3.5 bg-surface-subtle rounded-[6px] mb-4">
              <p className="m-0 text-[13.5px] text-ink-secondary max-w-[72ch]">{forwardHorizon.objective}</p>
              <div className="flex flex-wrap gap-5 font-mono text-[13px] text-ink tabular-nums">
                <span>
                  Upcoming Catalysts: <strong>{forwardHorizon.catalyst_count}</strong>
                </span>
                <span>
                  Avg Budget Shift: <strong>{avgForwardMult.toFixed(2)}x</strong>
                </span>
              </div>
            </div>
            <div className="overflow-x-auto border border-border rounded-[6px]">
              <table className="w-full border-collapse text-[13px] bg-surface">
                <thead>
                  <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                    <th className="py-2.5 px-3 text-left">Upcoming Real Catalyst</th>
                    <th className="py-2.5 px-3 text-left">Date (IST)</th>
                    <th className="py-2.5 px-3 text-right">Lead Window</th>
                    <th className="py-2.5 px-3 text-left">Target Sections</th>
                    <th className="py-2.5 px-3 text-right">Suggested Shift</th>
                    <th className="py-2.5 px-3 text-right">Stock Buffer</th>
                    <th className="py-2.5 px-3 text-left">Preparation Guidance</th>
                  </tr>
                </thead>
                <tbody>
                  {(forwardHorizon.items ?? []).length ? (
                    forwardHorizon.items.map((it, idx) => {
                      const bufferPct = Math.min(55, Math.max(15, Math.round((it.budget_multiplier - 1) * 75)));
                      return (
                        <tr key={`${it.title}-${idx}`} className="border-b border-border last:border-b-0 hover:bg-[#fafbfd]">
                          <td className="py-2.5 px-3">
                            <div className="font-semibold text-ink">{it.title}</div>
                            <div className="text-xs text-ink-muted">{humanizeCode(it.catalyst_type)}</div>
                          </td>
                          <td className="py-2.5 px-3 font-mono text-xs whitespace-nowrap">{it.start_date_ist}</td>
                          <td className="py-2.5 px-3 text-right font-mono text-[12.5px] tabular-nums">T+{it.days_away}d</td>
                          <td className="py-2.5 px-3 text-ink-secondary">
                            {(it.target_categories ?? []).slice(0, 2).map(humanizeCode).join(', ')}
                          </td>
                          <td className="py-2.5 px-3 text-right font-mono text-[12.5px] font-semibold text-ink tabular-nums">
                            {it.budget_multiplier.toFixed(2)}x
                          </td>
                          <td className="py-2.5 px-3 text-right font-mono text-[12.5px] font-semibold text-warn tabular-nums">
                            +{bufferPct}%
                          </td>
                          <td className="py-2.5 px-3 text-ink-secondary">
                            Pre-stage +{bufferPct}% inventory on top SKUs in {humanizeCode(it.lead_category)} ahead of{' '}
                            {it.start_date_ist}.
                          </td>
                        </tr>
                      );
                    })
                  ) : (
                    <tr>
                      <td colSpan={7} className="py-6 text-center text-ink-muted">
                        No forward catalysts scheduled in this window.
                      </td>
                    </tr>
                  )}
                </tbody>
              </table>
            </div>
          </div>
        )}
      </section>

      {/* 3. Real-Signal Matrix & Data Provenance Workspace */}
      <section
        id="workspace"
        aria-label="Real Signal Matrix and Data Sources"
        className="scroll-mt-20 bg-surface border border-border rounded-[10px] p-6 sm:px-7 sm:py-6"
      >
        <div className="flex flex-wrap gap-1.5 border-b border-border mb-4" role="tablist" aria-label="Signal Workspace Views">
          {(
            [
              ['matrix', '13-Section Real Signal Matrix'],
              ['sources', 'Live vs. Optional Synthetic Data Sources'],
            ] as const
          ).map(([id, label]) => (
            <button
              key={id}
              type="button"
              role="tab"
              aria-selected={activeTab === id}
              onClick={() => setActiveTab(id)}
              className={`px-3.5 py-2.5 text-[13.5px] font-semibold border-b-2 whitespace-nowrap shrink-0 transition-colors cursor-pointer ${
                activeTab === id
                  ? 'border-accent text-accent'
                  : 'border-transparent text-ink-muted hover:text-ink'
              }`}
            >
              {label}
            </button>
          ))}
        </div>

        {/* Tab 1: 13-Section Real Signal Matrix + Live Weather Stress-Test */}
        {activeTab === 'matrix' && (
          <div className="flex flex-col gap-5">
            {/* Weather / AQI What-If Stress Tester */}
            <div
              className="flex flex-wrap items-center justify-between gap-3 px-4 py-3 bg-surface-subtle rounded-[6px]"
              aria-label="Live Weather What-If Stress Test"
            >
              <div className="flex flex-wrap items-center gap-3.5">
                <strong className="text-[13px] text-ink whitespace-nowrap">Weather What-If Override</strong>
                <label className="flex items-center gap-1.5 text-[12.5px] text-ink-secondary">
                  Rain (mm)
                  <input
                    type="range"
                    min={0}
                    max={25}
                    step={0.5}
                    value={simRain}
                    onChange={(e) => setSimRain(Number(e.target.value))}
                    className="w-20"
                  />
                  <strong className="font-mono text-[12px] text-ink min-w-[34px] tabular-nums">
                    {simRain.toFixed(1)}
                  </strong>
                </label>
                <label className="flex items-center gap-1.5 text-[12.5px] text-ink-secondary">
                  Temp
                  <input
                    type="range"
                    min={16}
                    max={44}
                    step={0.5}
                    value={simTemp}
                    onChange={(e) => setSimTemp(Number(e.target.value))}
                    className="w-20"
                  />
                  <strong className="font-mono text-[12px] text-ink min-w-[34px] tabular-nums">
                    {simTemp.toFixed(1)}°
                  </strong>
                </label>
                <label className="flex items-center gap-1.5 text-[12.5px] text-ink-secondary">
                  AQI
                  <input
                    type="range"
                    min={35}
                    max={420}
                    step={5}
                    value={simAqi}
                    onChange={(e) => setSimAqi(Number(e.target.value))}
                    className="w-20"
                  />
                  <strong className="font-mono text-[12px] text-ink min-w-[30px] tabular-nums">{simAqi}</strong>
                </label>
              </div>
              <div className="flex flex-wrap items-center gap-2">
                <button
                  type="button"
                  disabled={simulating}
                  onClick={() =>
                    onSimulate({
                      pin_code: detail.pin_code,
                      precip_mm: simRain,
                      apparent_temp_c: simTemp,
                      us_aqi: simAqi,
                    })
                  }
                  className="px-3.5 py-1.5 text-[12.5px] font-semibold text-white bg-accent hover:bg-accent-hover rounded-[6px] whitespace-nowrap shrink-0 cursor-pointer disabled:opacity-50"
                >
                  {simulating ? 'Updating…' : 'Apply Weather Test'}
                </button>
                <button
                  type="button"
                  disabled={simulating}
                  onClick={() =>
                    onSimulate({
                      pin_code: detail.pin_code,
                      force_oos_category: brief.primary_category,
                    })
                  }
                  className="px-3 py-1.5 text-[12.5px] font-medium text-ink-secondary bg-surface border border-border-strong hover:bg-surface-subtle hover:text-ink rounded-[6px] whitespace-nowrap shrink-0 cursor-pointer"
                >
                  Test Top-Section OOS
                </button>
                <button
                  type="button"
                  disabled={simulating}
                  onClick={() => onSimulate({ pin_code: detail.pin_code, reset: true })}
                  className="px-3 py-1.5 text-[12.5px] font-medium text-ink-secondary bg-surface border border-border-strong hover:bg-surface-subtle hover:text-ink rounded-[6px] whitespace-nowrap shrink-0 cursor-pointer"
                >
                  Reset to Live
                </button>
              </div>
            </div>

            {/* 4-Factor Real Signal Attribution Bars */}
            <div>
              <div className="flex flex-wrap items-center justify-between gap-2 mb-3">
                <span className="text-[13.5px] font-bold text-ink">
                  Real External Signal Attribution Across All 13 Sections
                </span>
                <div className="flex flex-wrap gap-3.5 text-[12px] text-ink-muted">
                  {REAL_FACTOR_COLORS.map(([k, color, label]) => (
                    <span key={k} className="inline-flex items-center gap-1.5">
                      <span className="w-2.5 h-2.5 rounded-[2px] inline-block" style={{ backgroundColor: color }} />
                      {label}
                    </span>
                  ))}
                </div>
              </div>

              <div className="flex flex-col gap-1.5">
                {recs.map((r) => {
                  const rScore = Number(r.real_signal_score ?? r.composite_score ?? 0);
                  const rawRealSum =
                    Math.max(0, Number(r.factor_breakdown?.weather_aqi ?? 0)) +
                    Math.max(0, Number(r.factor_breakdown?.nearby_events_pois ?? 0)) +
                    Math.max(0, Number(r.factor_breakdown?.sports_schedule ?? 0)) +
                    Math.max(0, Number(r.factor_breakdown?.road_traffic ?? 0));
                  return (
                    <div
                      key={r.sku_category}
                      className="grid grid-cols-[150px_1fr_54px] sm:grid-cols-[220px_1fr_64px] items-center gap-3 text-[12.5px]"
                    >
                      <div className="font-mono text-[11.5px] text-ink-secondary truncate" title={r.sku_category}>
                        {humanizeCode(r.sku_category)}
                      </div>
                      <div className="h-3.5 bg-surface-subtle rounded-[3px] flex overflow-hidden">
                        {r.wms_gate_status === 'SUPPRESSED_OUT_OF_STOCK' && rScore === 0 ? (
                          <div className="h-full w-full bg-[#fecaca]" title="Suppressed: Live Out of Stock" />
                        ) : (
                          REAL_FACTOR_COLORS.map(([k, color, label]) => {
                            const val = Math.max(0, Number(r.factor_breakdown?.[k] ?? 0));
                            if (val <= 0 || rawRealSum <= 0) return null;
                            const segPct = (val / rawRealSum) * Math.min(100, rScore);
                            return (
                              <div
                                key={k}
                                className="h-full"
                                style={{ width: `${segPct}%`, backgroundColor: color }}
                                title={`${label}: +${val.toFixed(1)} raw pts`}
                              />
                            );
                          })
                        )}
                      </div>
                      <div className="text-right font-mono font-semibold tabular-nums text-ink">
                        {rScore.toFixed(1)}
                      </div>
                    </div>
                  );
                })}
              </div>
            </div>

            {/* 13-Section Real Signal Breakdown Table */}
            <div className="overflow-x-auto border border-border rounded-[6px]">
              <table className="w-full border-collapse text-[12.5px] bg-surface">
                <thead>
                  <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                    <th className="py-2.5 px-3 text-left">Section</th>
                    <th className="py-2.5 px-3 text-right">Real Score</th>
                    <th className="py-2.5 px-3 text-right">Est. Lift</th>
                    <th className="py-2.5 px-3 text-right">Budget Shift</th>
                    <th className="py-2.5 px-3 text-right">Stock Buffer</th>
                    <th className="py-2.5 px-3 text-right">Weather/AQI</th>
                    <th className="py-2.5 px-3 text-right">Events/POIs</th>
                    <th className="py-2.5 px-3 text-right">Sports</th>
                    <th className="py-2.5 px-3 text-right">Traffic</th>
                  </tr>
                </thead>
                <tbody>
                  {recs.map((r) => {
                    const rScore = Number(r.real_signal_score ?? r.composite_score ?? 0);
                    const rLift = Number(r.expected_demand_lift_pct ?? 0);
                    const rMult = Number(r.recommended_budget_multiplier ?? 1.0);
                    const rBuf = Number(r.recommended_stock_buffer_pct ?? 0);
                    return (
                      <tr key={r.sku_category} className="border-b border-border last:border-b-0 hover:bg-[#fafbfd]">
                        <td className="py-2 px-3 font-semibold text-ink">{humanizeCode(r.sku_category)}</td>
                        <td className="py-2 px-3 text-right font-mono font-semibold tabular-nums">
                          {rScore.toFixed(1)}
                        </td>
                        <td className="py-2 px-3 text-right font-mono text-ok font-semibold tabular-nums">
                          +{rLift.toFixed(0)}%
                        </td>
                        <td className="py-2 px-3 text-right font-mono tabular-nums">{rMult.toFixed(2)}x</td>
                        <td className="py-2 px-3 text-right font-mono tabular-nums">+{rBuf}%</td>
                        <td className="py-2 px-3 text-right font-mono text-ink-secondary tabular-nums">
                          {r.factor_breakdown.weather_aqi.toFixed(1)}
                        </td>
                        <td className="py-2 px-3 text-right font-mono text-ink-secondary tabular-nums">
                          {r.factor_breakdown.nearby_events_pois.toFixed(1)}
                        </td>
                        <td className="py-2 px-3 text-right font-mono text-ink-secondary tabular-nums">
                          {r.factor_breakdown.sports_schedule.toFixed(1)}
                        </td>
                        <td className="py-2 px-3 text-right font-mono text-ink-secondary tabular-nums">
                          {r.factor_breakdown.road_traffic.toFixed(1)}
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>

            {/* Live External Signal Telemetry Details (Sports, Road Traffic, Nearby POIs) */}
            <div className="grid grid-cols-1 lg:grid-cols-3 gap-5">
              <div>
                <h4 className="text-[14px] font-bold text-ink mb-2">Sports Schedule</h4>
                <div className="overflow-x-auto border border-border rounded-[6px]">
                  <table className="w-full border-collapse text-[12.5px] bg-surface">
                    <thead>
                      <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                        <th className="py-2 px-3 text-left">Match</th>
                        <th className="py-2 px-3 text-left">Phase</th>
                        <th className="py-2 px-3 text-right">Impact</th>
                      </tr>
                    </thead>
                    <tbody>
                      {(sig.sports_schedule?.active_matches ?? []).length ? (
                        sig.sports_schedule.active_matches.map((m, i) => (
                          <tr key={`${m.match_name}-${i}`} className="border-b border-border last:border-b-0">
                            <td className="py-2 px-3">
                              <div className="font-semibold text-ink">{m.match_name}</div>
                              <div className="text-[11px] text-ink-muted">
                                {m.league || ''} · {m.venue || ''}
                              </div>
                            </td>
                            <td className="py-2 px-3">
                              <StatusText value={m.phase} />
                            </td>
                            <td className="py-2 px-3 text-right font-mono tabular-nums">
                              {m.effective_intensity.toFixed(2)}
                            </td>
                          </tr>
                        ))
                      ) : (
                        <tr>
                          <td colSpan={3} className="py-5 text-center text-ink-muted">
                            No active or upcoming matches in window.
                          </td>
                        </tr>
                      )}
                    </tbody>
                  </table>
                </div>
              </div>

              <div>
                <h4 className="text-[14px] font-bold text-ink mb-2">Road Traffic Telemetry</h4>
                <div className="overflow-x-auto border border-border rounded-[6px]">
                  <table className="w-full border-collapse text-[12.5px] bg-surface">
                    <thead>
                      <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                        <th className="py-2 px-3 text-left">Metric</th>
                        <th className="py-2 px-3 text-right">Value</th>
                      </tr>
                    </thead>
                    <tbody>
                      {[
                        ['Data Source', sig.road_traffic?.data_source || '—'],
                        ['Traffic Level', humanizeCode(sig.road_traffic?.traffic_level)],
                        ['Current Speed', `${sig.road_traffic?.current_speed_kmh ?? 0} km/h`],
                        ['Free-Flow Speed', `${sig.road_traffic?.free_flow_speed_kmh ?? 0} km/h`],
                        ['Congestion Index', Number(sig.road_traffic?.congestion_index ?? 0).toFixed(2)],
                        ['Rider Delay', `+${sig.road_traffic?.estimated_rider_delay_min ?? 0} min`],
                      ].map(([k, v]) => (
                        <tr key={k} className="border-b border-border last:border-b-0">
                          <td className="py-2 px-3 text-ink-secondary">{k}</td>
                          <td className="py-2 px-3 text-right font-mono tabular-nums">{v}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>

              <div>
                <h4 className="text-[14px] font-bold text-ink mb-2">Nearby Venues &amp; POIs</h4>
                <div className="overflow-x-auto border border-border rounded-[6px]">
                  <table className="w-full border-collapse text-[12.5px] bg-surface">
                    <thead>
                      <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                        <th className="py-2 px-3 text-left">Venue / POI</th>
                        <th className="py-2 px-3 text-left">Type</th>
                        <th className="py-2 px-3 text-right">km</th>
                        <th className="py-2 px-3 text-right">Crowd</th>
                      </tr>
                    </thead>
                    <tbody>
                      {(sig.nearby_events_pois?.nearby_pois ?? []).map((p) => (
                        <tr key={p.poi_name} className="border-b border-border last:border-b-0">
                          <td className="py-2 px-3 font-semibold text-ink">{p.poi_name}</td>
                          <td className="py-2 px-3 text-ink-secondary">{humanizeCode(p.poi_type)}</td>
                          <td className="py-2 px-3 text-right font-mono tabular-nums">{p.distance_km.toFixed(1)}</td>
                          <td className="py-2 px-3 text-right font-mono tabular-nums">{p.crowd_index.toFixed(2)}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            </div>
          </div>
        )}

        {/* Tab 2: Live External Feeds vs. Optional Synthetic Sandbox Feeds */}
        {activeTab === 'sources' && (
          <div className="flex flex-col gap-5">
            <div>
              <h3 className="text-[14.5px] font-bold text-ink m-0">
                Active Real Signal Feeds (100% Drive Section Ranking)
              </h3>
              <p className="text-[13px] text-ink-muted m-0 mt-0.5 mb-3">
                Only these live external feeds determine which section wins in each pin code.
              </p>
              <div className="overflow-x-auto border border-border rounded-[6px]">
                <table className="w-full border-collapse text-[12.5px] bg-surface">
                  <thead>
                    <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                      <th className="py-2 px-3 text-left">Real Data Stream</th>
                      <th className="py-2 px-3 text-left">Active Mode</th>
                      <th className="py-2 px-3 text-left">Availability</th>
                      <th className="py-2 px-3 text-left">Kafka Topic</th>
                      <th className="py-2 px-3 text-left">Free Tier / Fallback</th>
                    </tr>
                  </thead>
                  <tbody>
                    {liveSources.map((s) => (
                      <tr key={s.factor_id} className="border-b border-border last:border-b-0">
                        <td className="py-2 px-3 font-semibold text-ink">{s.name}</td>
                        <td className="py-2 px-3">
                          <StatusText value={s.active_mode} />
                        </td>
                        <td className="py-2 px-3 font-mono text-xs">{s.availability}</td>
                        <td className="py-2 px-3 font-mono text-xs">{s.kafka_topic}</td>
                        <td className="py-2 px-3 text-ink-secondary">{s.free_tier}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>

            <div>
              <h3 className="text-[14.5px] font-bold text-ink m-0">
                Optional Seller Integrations / Synthetic Sandbox Feeds (Never Override Ranking)
              </h3>
              <p className="text-[13px] text-ink-muted m-0 mt-0.5 mb-3">
                Used only when you connect your own store ERP/POS/WMS webhooks or open the optional Synthetic Demo above.
              </p>
              <div className="overflow-x-auto border border-border rounded-[6px]">
                <table className="w-full border-collapse text-[12.5px] bg-surface">
                  <thead>
                    <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                      <th className="py-2 px-3 text-left">Optional Seller Stream</th>
                      <th className="py-2 px-3 text-left">Current Mode</th>
                      <th className="py-2 px-3 text-left">Ranking Impact</th>
                      <th className="py-2 px-3 text-left">Integration Hook</th>
                    </tr>
                  </thead>
                  <tbody>
                    {sandboxSources.map((s) => (
                      <tr key={s.factor_id} className="border-b border-border last:border-b-0">
                        <td className="py-2 px-3 font-semibold text-ink">{s.name}</td>
                        <td className="py-2 px-3">
                          <StatusText value={s.active_mode} />
                        </td>
                        <td className="py-2 px-3 font-mono text-xs text-ink-muted">0 pts (Optional Sandbox Only)</td>
                        <td className="py-2 px-3 font-mono text-xs text-ink-secondary">{s.kafka_topic}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          </div>
        )}
      </section>
    </div>
  );
};
