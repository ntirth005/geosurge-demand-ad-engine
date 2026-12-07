import React, { useMemo, useState } from 'react';
import { humanizeCode } from '../lib/geosurgeLogic.ts';
import {
  ALL_SOURCE_TAGS,
  computeWaterfallBarWidthPct,
  filterStreamEvents,
  formatAgeLabel,
  formatConclusionDiffSummary,
  formatSignedPoints,
  getSourceTagMeta,
  summarizeSourceTagCounts,
} from '../lib/signalImpactLogic.ts';
import type { SevenPillarImpactResponse, SignalSourceTag } from '../lib/types.ts';

interface SignalImpactWorkspaceProps {
  data: SevenPillarImpactResponse | null;
  loading: boolean;
  refreshing: boolean;
  injectingPresetId: string | null;
  onRefreshLive: () => Promise<void>;
  onInjectPreset: (presetId: string) => Promise<void>;
  onResetSignals: () => Promise<void>;
}

export const SignalImpactWorkspace: React.FC<SignalImpactWorkspaceProps> = ({
  data,
  loading,
  refreshing,
  injectingPresetId,
  onRefreshLive,
  onInjectPreset,
  onResetSignals,
}) => {
  const [subTab, setSubTab] = useState<'stream' | 'fleet'>('stream');
  const [sourceTagFilter, setSourceTagFilter] = useState<'ALL' | SignalSourceTag>('ALL');
  const [searchQuery, setSearchQuery] = useState<string>('');

  const streamEvents = useMemo(() => data?.stream_events ?? [], [data]);
  const tagCounts = useMemo(() => summarizeSourceTagCounts(streamEvents), [streamEvents]);
  const filteredEvents = useMemo(
    () => filterStreamEvents(streamEvents, sourceTagFilter, searchQuery),
    [streamEvents, sourceTagFilter, searchQuery]
  );

  const maxAbsWaterfallPts = useMemo(() => {
    const items = data?.pillar_waterfall ?? [];
    return items.reduce((acc, item) => Math.max(acc, Math.abs(item.winner_delta_pts)), 12);
  }, [data]);

  if (loading && !data) {
    return (
      <section
        id="signal-impact"
        aria-label="Real-Time 7-Pillar Signal Impact"
        className="scroll-mt-20 bg-surface border border-border rounded-[10px] p-6 sm:px-7 sm:py-6"
      >
        <div className="h-5 w-72 bg-surface-subtle rounded mb-2 animate-pulse" />
        <div className="h-4 w-96 bg-surface-subtle rounded mb-5 animate-pulse" />
        <div className="grid grid-cols-1 sm:grid-cols-4 gap-4 py-4 border-y border-border mb-5">
          {[0, 1, 2, 3].map((i) => (
            <div key={i} className="h-12 bg-surface-subtle rounded animate-pulse" />
          ))}
        </div>
        <div className="flex flex-col gap-2">
          {[0, 1, 2, 3, 4].map((i) => (
            <div key={i} className="h-10 bg-surface-subtle rounded animate-pulse" />
          ))}
        </div>
      </section>
    );
  }

  if (!data) return null;

  const diff = data.conclusion_diff;
  const diffSummary = formatConclusionDiffSummary(diff);
  const hasOverrides = (data.active_overrides ?? []).length > 0;
  const busy = refreshing || injectingPresetId !== null;

  const diffBorderClass =
    diffSummary.tone === 'veto'
      ? 'border-l-[3px] border-l-[#DC2626] bg-[#FEF2F2]/60'
      : diffSummary.tone === 'shifted'
      ? 'border-l-[3px] border-l-[#4F46E5] bg-[#EEF2FF]/50'
      : 'border-l-[3px] border-l-border-strong bg-surface-subtle';

  const pipelineLabel =
    data.pipeline_mode === 'docker_clickhouse_live'
      ? 'ClickHouse Live OLAP (live_pillar_signals)'
      : 'Live Web Collectors + Causal Pulse';

  return (
    <section
      id="signal-impact"
      aria-label="Real-Time 7-Pillar Signal Impact and Live Stream Inspector"
      className="scroll-mt-20 bg-surface border border-border rounded-[10px] p-6 sm:px-7 sm:py-6 flex flex-col gap-5"
    >
      {/* 1. Section Header & Live Refresh Controls */}
      <div className="flex flex-wrap items-start justify-between gap-4 pb-4 border-b border-border">
        <div className="min-w-0 flex-1">
          <div className="flex flex-wrap items-center gap-2 text-[12px] font-mono text-ink-muted mb-1">
            <span>{data.connector_count} Isolated Connector Containers</span>
            <span aria-hidden="true">·</span>
            <span>{pipelineLabel}</span>
            <span aria-hidden="true">·</span>
            <span className="tabular-nums">Schema v{data.schema_version}</span>
          </div>
          <h2 className="text-[19px] font-bold tracking-[-0.02em] text-ink m-0">
            Real-Time 7-Pillar Signal Impact &amp; Stream Inspector — {data.zone_name} ({data.pin_code})
          </h2>
          <p className="text-[13.5px] text-ink-muted mt-1 mb-0 max-w-[78ch]">
            Inspect how live web feeds, causal market pulses, and operational circuit breakers decay over time and blend into the winning section. Inject any real-time event below to verify how conclusions react immediately.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2 shrink-0">
          <button
            type="button"
            disabled={busy}
            onClick={() => void onRefreshLive()}
            className="px-3.5 py-2 text-[12.5px] font-semibold text-white bg-accent hover:bg-accent-hover rounded-[6px] whitespace-nowrap shrink-0 cursor-pointer disabled:opacity-50"
          >
            {refreshing ? 'Refreshing Feeds…' : 'Refresh Live Web Feeds'}
          </button>
          <button
            type="button"
            disabled={busy || !hasOverrides}
            onClick={() => void onResetSignals()}
            className="px-3.5 py-2 text-[12.5px] font-medium text-ink-secondary bg-surface border border-border-strong hover:bg-surface-subtle hover:text-ink rounded-[6px] whitespace-nowrap shrink-0 cursor-pointer disabled:opacity-45"
          >
            Reset to Live Baseline
          </button>
        </div>
      </div>

      {/* 2. Real-Time Signal Injector Toolbar */}
      <div className="bg-surface-subtle rounded-[6px] px-4 py-3 flex flex-col gap-2.5">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <span className="text-[12.5px] font-bold text-ink">
            Real-Time Signal Injector (Non-Destructive Kafka Event Test)
          </span>
          {hasOverrides ? (
            <span className="font-mono text-[11.5px] text-[#4F46E5] font-semibold">
              Active Injections: {data.active_overrides.join(' · ')}
            </span>
          ) : (
            <span className="font-mono text-[11.5px] text-ink-muted">
              Click any trigger to emit a live v1.0 SignalEnvelope and observe the diff
            </span>
          )}
        </div>
        <div className="flex flex-wrap items-center gap-2" role="group" aria-label="Real-Time Signal Presets">
          {(data.available_presets ?? []).map((preset) => {
            const meta = getSourceTagMeta(preset.source_tag);
            const isInjecting = injectingPresetId === preset.preset_id;
            return (
              <button
                key={preset.preset_id}
                type="button"
                disabled={busy}
                title={`${preset.description} (${preset.connector_name})`}
                onClick={() => void onInjectPreset(preset.preset_id)}
                className="inline-flex items-center gap-2 px-3 py-1.5 text-[12px] font-semibold text-ink bg-surface border border-border-strong hover:border-accent hover:text-accent rounded-[6px] whitespace-nowrap shrink-0 transition-colors cursor-pointer disabled:opacity-50"
              >
                <span
                  className="w-1.5 h-1.5 rounded-[1px] shrink-0"
                  style={{ backgroundColor: preset.preset_id === 'stock_drop_veto' ? '#DC2626' : meta.dotColor }}
                  aria-hidden="true"
                />
                <span>{isInjecting ? 'Injecting…' : preset.label}</span>
              </button>
            );
          })}
        </div>
      </div>

      {/* 3. Authoritative Conclusion Diff Strip */}
      <div
        data-testid="conclusion-diff-strip"
        className={`rounded-[6px] border border-border px-4 py-3.5 ${diffBorderClass}`}
      >
        <div className="flex flex-wrap items-center justify-between gap-2 mb-2.5">
          <span
            className={`text-[12px] font-bold uppercase tracking-[0.04em] ${
              diffSummary.tone === 'veto'
                ? 'text-[#DC2626]'
                : diffSummary.tone === 'shifted'
                ? 'text-[#4F46E5]'
                : 'text-ink-secondary'
            }`}
          >
            {diffSummary.statusLabel}
          </span>
          <span className="text-[12px] text-ink-secondary">
            Deciding Pillar: <strong className="text-ink">{diff.deciding_pillar}</strong>
            {data.circuit_breaker_triggered && data.vetoed_sections.length > 0 && (
              <span className="ml-2 font-mono text-[11.5px] font-semibold text-[#DC2626]">
                · Vetoed: {data.vetoed_sections.map(humanizeCode).join(', ')}
              </span>
            )}
          </span>
        </div>

        <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-4">
          <div className="flex flex-col gap-0.5">
            <span className="text-[11.5px] font-medium text-ink-muted">Winning Section</span>
            <span
              data-testid="seven-pillar-winner"
              className="text-[14px] font-bold text-ink leading-snug"
            >
              {diffSummary.winnerTransition}
            </span>
            {data.runner_up_section && (
              <span className="text-[11.5px] text-ink-muted font-mono tabular-nums">
                Runner-Up: {humanizeCode(data.runner_up_section)} ({data.runner_up_score.toFixed(1)})
              </span>
            )}
          </div>

          <div className="flex flex-col gap-0.5">
            <span className="text-[11.5px] font-medium text-ink-muted">Blended 7-Pillar Score</span>
            <span className="font-mono text-[16px] font-semibold text-ink tabular-nums">
              {diff.current_winner_score.toFixed(1)} / 100{' '}
              {diff.has_active_overrides && (
                <span className={diff.score_delta >= 0 ? 'text-[#16A34A] text-[13px]' : 'text-[#DC2626] text-[13px]'}>
                  ({diffSummary.scoreDeltaText})
                </span>
              )}
            </span>
            <span className="text-[11.5px] text-ink-muted font-mono tabular-nums">
              Baseline: {diff.baseline_winner_score.toFixed(1)} / 100
            </span>
          </div>

          <div className="flex flex-col gap-0.5">
            <span className="text-[11.5px] font-medium text-ink-muted">Est. Demand Lift</span>
            <span className="font-mono text-[16px] font-semibold text-ok tabular-nums">
              +{diff.current_demand_lift_pct.toFixed(1)}%{' '}
              {diff.has_active_overrides && (
                <span
                  className={
                    diff.demand_lift_delta_pct >= 0 ? 'text-[#16A34A] text-[13px]' : 'text-[#DC2626] text-[13px]'
                  }
                >
                  ({diffSummary.liftDeltaText})
                </span>
              )}
            </span>
            <span className="text-[11.5px] text-ink-muted font-mono tabular-nums">
              Baseline: +{diff.baseline_demand_lift_pct.toFixed(1)}%
            </span>
          </div>

          <div className="flex flex-col gap-0.5">
            <span className="text-[11.5px] font-medium text-ink-muted">Budget Multiplier</span>
            <span className="font-mono text-[16px] font-semibold text-ink tabular-nums">
              {diff.current_budget_multiplier.toFixed(2)}x{' '}
              {diff.has_active_overrides && (
                <span
                  className={
                    diff.budget_multiplier_delta >= 0 ? 'text-[#16A34A] text-[13px]' : 'text-[#DC2626] text-[13px]'
                  }
                >
                  ({diffSummary.budgetDeltaText})
                </span>
              )}
            </span>
            <span className="text-[11.5px] text-ink-muted font-mono tabular-nums">
              Baseline: {diff.baseline_budget_multiplier.toFixed(2)}x
            </span>
          </div>
        </div>
      </div>

      {/* 4. Live 7-Pillar (+ Auto-Discovered) Contribution Waterfall */}
      <div>
        <div className="flex flex-wrap items-center justify-between gap-2 mb-2.5">
          <h3 className="text-[14.5px] font-bold text-ink m-0">
            7-Pillar Contribution Waterfall for {humanizeCode(data.winner_section)}
          </h3>
          <span className="font-mono text-[11.5px] text-ink-muted tabular-nums">
            Exponential half-life decay: weight × 0.5^(age / half_life)
          </span>
        </div>

        <div className="overflow-x-auto border border-border rounded-[6px]">
          <table className="w-full border-collapse text-[12.5px] bg-surface">
            <thead>
              <tr className="bg-surface-subtle border-b border-border text-[11.5px] font-semibold text-ink-secondary">
                <th className="py-2 px-3 text-left whitespace-nowrap">Pillar &amp; Emitting Container</th>
                <th className="py-2 px-3 text-left whitespace-nowrap">Source Tag</th>
                <th className="py-2 px-3 text-left">Live Signal Observation</th>
                <th className="py-2 px-3 text-right whitespace-nowrap">Freshness</th>
                <th className="py-2 px-3 text-right whitespace-nowrap min-w-[165px]">Impact on Winner</th>
              </tr>
            </thead>
            <tbody>
              {(data.pillar_waterfall ?? []).map((item) => {
                const tagMeta = getSourceTagMeta(item.source_tag);
                const barWidth = computeWaterfallBarWidthPct(item, maxAbsWaterfallPts);
                const barColor = item.is_veto
                  ? '#DC2626'
                  : item.winner_delta_pts < 0
                  ? '#DC2626'
                  : item.is_auto_discovered
                  ? '#4F46E5'
                  : tagMeta.dotColor;

                return (
                  <tr
                    key={item.pillar_id}
                    className="border-b border-border last:border-b-0 hover:bg-[#fafbfd]"
                  >
                    <td className="py-2.5 px-3 align-top">
                      <div className="font-semibold text-ink leading-snug flex flex-wrap items-center gap-1.5">
                        <span>{item.label}</span>
                        {item.is_auto_discovered && (
                          <span className="font-mono text-[10.5px] font-semibold text-[#4F46E5]">
                            [Auto-Discovered]
                          </span>
                        )}
                      </div>
                      <div className="font-mono text-[11px] text-ink-muted mt-0.5">
                        {item.connector_name} · {item.kafka_topic}
                      </div>
                    </td>

                    <td className="py-2.5 px-3 align-top whitespace-nowrap">
                      <span className={`inline-flex items-center gap-1.5 font-mono text-[11px] font-semibold ${tagMeta.textClass}`}>
                        <span
                          className="w-1.5 h-1.5 rounded-[1px] shrink-0"
                          style={{ backgroundColor: tagMeta.dotColor }}
                          aria-hidden="true"
                        />
                        {tagMeta.shortLabel}
                      </span>
                    </td>

                    <td className="py-2.5 px-3 align-top text-ink-secondary max-w-[440px]">
                      {item.headline_summary}
                    </td>

                    <td className="py-2.5 px-3 align-top text-right font-mono text-[11.5px] tabular-nums whitespace-nowrap">
                      <div className="font-semibold text-ink">{item.decay_pct.toFixed(0)}%</div>
                      <div className="text-[11px] text-ink-muted">{formatAgeLabel(item.age_minutes)}</div>
                    </td>

                    <td className="py-2.5 px-3 align-top text-right whitespace-nowrap">
                      <div
                        className={`font-mono text-[12px] font-semibold tabular-nums mb-1 ${
                          item.is_veto || item.winner_delta_pts < 0
                            ? 'text-[#DC2626]'
                            : item.winner_delta_pts > 0
                            ? 'text-ink'
                            : 'text-ink-muted'
                        }`}
                      >
                        {formatSignedPoints(item.winner_delta_pts, item.is_veto)}
                      </div>
                      <div className="h-1.5 w-full bg-surface-subtle rounded-[2px] overflow-hidden">
                        <div
                          className="h-full transition-all duration-200"
                          style={{ width: `${barWidth}%`, backgroundColor: barColor }}
                        />
                      </div>
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </div>

      {/* 5. High-Density Stream Inspector & 11-Connector Fleet Tabs */}
      <div className="pt-1">
        <div
          className="flex flex-wrap items-center justify-between gap-3 border-b border-border mb-3.5"
          role="tablist"
          aria-label="Signal Telemetry Views"
        >
          <div className="flex items-center gap-1.5">
            <button
              type="button"
              role="tab"
              aria-selected={subTab === 'stream'}
              onClick={() => setSubTab('stream')}
              className={`px-3 py-2 text-[13px] font-semibold border-b-2 whitespace-nowrap shrink-0 cursor-pointer transition-colors ${
                subTab === 'stream'
                  ? 'border-accent text-accent'
                  : 'border-transparent text-ink-muted hover:text-ink'
              }`}
            >
              Live Stream Inspector ({streamEvents.length})
            </button>
            <button
              type="button"
              role="tab"
              aria-selected={subTab === 'fleet'}
              onClick={() => setSubTab('fleet')}
              className={`px-3 py-2 text-[13px] font-semibold border-b-2 whitespace-nowrap shrink-0 cursor-pointer transition-colors ${
                subTab === 'fleet'
                  ? 'border-accent text-accent'
                  : 'border-transparent text-ink-muted hover:text-ink'
              }`}
            >
              11 Isolated Docker Connectors ({data.connector_registry.length})
            </button>
          </div>
          <span className="font-mono text-[11.5px] text-ink-muted tabular-nums pb-1">
            Regex auto-discovery: subscribePattern=&quot;signals\..*&quot;
          </span>
        </div>

        {subTab === 'stream' ? (
          <div className="flex flex-col gap-3">
            {/* Filter & Search Bar */}
            <div className="flex flex-wrap items-center justify-between gap-3">
              <div className="flex flex-wrap items-center gap-1.5" role="group" aria-label="Filter by Source Tag">
                <button
                  type="button"
                  aria-pressed={sourceTagFilter === 'ALL'}
                  onClick={() => setSourceTagFilter('ALL')}
                  className={`px-2.5 py-1 text-[11.5px] font-mono font-semibold rounded-[5px] border whitespace-nowrap shrink-0 cursor-pointer ${
                    sourceTagFilter === 'ALL'
                      ? 'bg-ink text-white border-ink'
                      : 'bg-surface text-ink-secondary border-border-strong hover:text-ink'
                  }`}
                >
                  ALL ({tagCounts.ALL})
                </button>
                {ALL_SOURCE_TAGS.map((tag) => {
                  const meta = getSourceTagMeta(tag);
                  const active = sourceTagFilter === tag;
                  return (
                    <button
                      key={tag}
                      type="button"
                      aria-pressed={active}
                      onClick={() => setSourceTagFilter(tag)}
                      className={`inline-flex items-center gap-1.5 px-2.5 py-1 text-[11.5px] font-mono font-semibold rounded-[5px] border whitespace-nowrap shrink-0 cursor-pointer ${
                        active
                          ? 'bg-ink text-white border-ink'
                          : 'bg-surface text-ink-secondary border-border-strong hover:text-ink'
                      }`}
                    >
                      <span
                        className="w-1.5 h-1.5 rounded-[1px]"
                        style={{ backgroundColor: active ? '#FFFFFF' : meta.dotColor }}
                        aria-hidden="true"
                      />
                      {tag} ({tagCounts[tag]})
                    </button>
                  );
                })}
              </div>

              <div className="flex items-center gap-2 w-full sm:w-auto">
                <input
                  type="search"
                  aria-label="Search live signal stream"
                  placeholder="Search connector, topic, headline…"
                  value={searchQuery}
                  onChange={(e) => setSearchQuery(e.target.value)}
                  className="w-full sm:w-64 px-3 py-1.5 text-[12.5px] rounded-[6px] border border-border-strong bg-surface text-ink placeholder:text-ink-muted"
                />
                {(sourceTagFilter !== 'ALL' || searchQuery.trim() !== '') && (
                  <button
                    type="button"
                    onClick={() => {
                      setSourceTagFilter('ALL');
                      setSearchQuery('');
                    }}
                    className="px-2.5 py-1.5 text-[12px] font-medium text-ink-secondary border border-border-strong rounded-[6px] hover:text-ink whitespace-nowrap shrink-0 cursor-pointer"
                  >
                    Clear
                  </button>
                )}
              </div>
            </div>

            {/* High-Density 40px Row Stream Table */}
            <div className="overflow-x-auto border border-border rounded-[6px]">
              <table className="w-full border-collapse text-[12px] bg-surface">
                <thead>
                  <tr className="bg-surface-subtle border-b border-border text-[11.5px] font-semibold text-ink-secondary h-9">
                    <th className="px-3 text-left whitespace-nowrap">Connector</th>
                    <th className="px-3 text-left whitespace-nowrap">Kafka Topic</th>
                    <th className="px-3 text-left whitespace-nowrap">Source Tag</th>
                    <th className="px-3 text-left">Signal Headline</th>
                    <th className="px-3 text-left whitespace-nowrap">Target Section</th>
                    <th className="px-3 text-right whitespace-nowrap">Decay</th>
                    <th className="px-3 text-right whitespace-nowrap">Delta</th>
                  </tr>
                </thead>
                <tbody>
                  {filteredEvents.length > 0 ? (
                    filteredEvents.map((ev) => {
                      const tagMeta = getSourceTagMeta(ev.source_tag);
                      return (
                        <tr
                          key={ev.event_id}
                          className="h-10 border-b border-border last:border-b-0 hover:bg-[#fafbfd]"
                        >
                          <td className="px-3 font-mono text-[11.5px] font-semibold text-ink whitespace-nowrap">
                            {ev.connector_name}
                          </td>
                          <td className="px-3 font-mono text-[11.5px] text-ink-muted whitespace-nowrap">
                            {ev.kafka_topic}
                          </td>
                          <td className="px-3 whitespace-nowrap">
                            <span
                              className={`inline-flex items-center gap-1.5 font-mono text-[11px] font-semibold ${tagMeta.textClass}`}
                            >
                              <span
                                className="w-1.5 h-1.5 rounded-[1px]"
                                style={{ backgroundColor: tagMeta.dotColor }}
                                aria-hidden="true"
                              />
                              {ev.source_tag}
                            </span>
                          </td>
                          <td className="px-3 text-ink-secondary max-w-[360px] truncate" title={ev.headline_summary}>
                            {ev.headline_summary}
                          </td>
                          <td className="px-3 font-medium text-ink whitespace-nowrap">
                            {humanizeCode(ev.target_section)}
                          </td>
                          <td className="px-3 text-right font-mono tabular-nums text-ink-muted whitespace-nowrap">
                            {ev.decay_pct.toFixed(0)}%
                          </td>
                          <td
                            className={`px-3 text-right font-mono font-semibold tabular-nums whitespace-nowrap ${
                              ev.top_delta_pts < 0 ? 'text-[#DC2626]' : 'text-ink'
                            }`}
                          >
                            {formatSignedPoints(ev.top_delta_pts, ev.top_delta_pts <= -45)}
                          </td>
                        </tr>
                      );
                    })
                  ) : (
                    <tr>
                      <td colSpan={7} className="py-8 px-4 text-center text-ink-muted">
                        <div className="mb-2 text-[13px] font-medium text-ink-secondary">
                          No live stream signals match the active source filter or search query.
                        </div>
                        <button
                          type="button"
                          onClick={() => {
                            setSourceTagFilter('ALL');
                            setSearchQuery('');
                          }}
                          className="px-3 py-1.5 text-[12px] font-semibold text-accent border border-border-strong rounded-[6px] hover:bg-surface-subtle cursor-pointer"
                        >
                          Reset Stream Filters
                        </button>
                      </td>
                    </tr>
                  )}
                </tbody>
              </table>
            </div>
          </div>
        ) : (
          <div className="overflow-x-auto border border-border rounded-[6px]">
            <table className="w-full border-collapse text-[12px] bg-surface">
              <thead>
                <tr className="bg-surface-subtle border-b border-border text-[11.5px] font-semibold text-ink-secondary h-9">
                  <th className="px-2.5 text-left whitespace-nowrap">Docker Container</th>
                  <th className="px-2.5 text-left">Ingestion Archetype</th>
                  <th className="px-2.5 text-left">Provider</th>
                  <th className="px-2.5 text-left">Kafka Topic(s)</th>
                  <th className="px-2.5 text-right whitespace-nowrap">Cadence</th>
                  <th className="px-2.5 text-left whitespace-nowrap">Source Tag</th>
                  <th className="px-2.5 text-right whitespace-nowrap">RAM</th>
                </tr>
              </thead>
              <tbody>
                {(data.connector_registry ?? []).map((conn) => {
                  const tagMeta = getSourceTagMeta(conn.source_tag);
                  return (
                    <tr
                      key={conn.connector_id}
                      className="border-b border-border last:border-b-0 hover:bg-[#fafbfd]"
                    >
                      <td className="py-2 px-2.5 font-mono text-[11px] font-semibold text-ink whitespace-nowrap">
                        {conn.container_name}
                      </td>
                      <td className="py-2 px-2.5 text-ink-secondary max-w-[200px] leading-snug">
                        {conn.archetype}
                      </td>
                      <td className="py-2 px-2.5 text-ink-secondary max-w-[210px] leading-snug">
                        {conn.provider}
                      </td>
                      <td className="py-2 px-2.5 font-mono text-[11px] text-ink-muted max-w-[210px] break-words leading-snug">
                        {conn.kafka_topics.join(', ')}
                      </td>
                      <td className="py-2 px-2.5 text-right font-mono tabular-nums text-ink whitespace-nowrap">
                        {conn.cadence_label}
                      </td>
                      <td className="py-2 px-2.5 whitespace-nowrap">
                        <span
                          className={`inline-flex items-center gap-1.5 font-mono text-[11px] font-semibold ${tagMeta.textClass}`}
                        >
                          <span
                            className="w-1.5 h-1.5 rounded-[1px]"
                            style={{ backgroundColor: tagMeta.dotColor }}
                            aria-hidden="true"
                          />
                          {conn.source_tag}
                        </span>
                      </td>
                      <td className="py-2 px-2.5 text-right font-mono tabular-nums text-ink-muted whitespace-nowrap">
                        {conn.mem_limit}
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
      </div>
    </section>
  );
};
