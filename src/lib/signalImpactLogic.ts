import { humanizeCode } from './geosurgeLogic.ts';
import type {
  ConclusionDiff,
  PillarWaterfallItem,
  SignalSourceTag,
  StreamSignalEvent,
} from './types.ts';

export interface SourceTagVisualMeta {
  tag: SignalSourceTag;
  label: string;
  shortLabel: string;
  textClass: string;
  dotColor: string;
}

export const ALL_SOURCE_TAGS: readonly SignalSourceTag[] = [
  'LIVE_WEB',
  'CALENDAR_GEO',
  'LIVE_DOCKER_ML',
  'LIVE_DOCKER_OPS',
  'CAUSAL_SYNTHETIC',
] as const;

export function getSourceTagMeta(tag: SignalSourceTag): SourceTagVisualMeta {
  switch (tag) {
    case 'LIVE_WEB':
      return {
        tag,
        label: 'Live Web Feed',
        shortLabel: 'LIVE_WEB',
        textClass: 'text-[#16A34A]',
        dotColor: '#16A34A',
      };
    case 'CALENDAR_GEO':
      return {
        tag,
        label: 'Calendar & Geo',
        shortLabel: 'CALENDAR_GEO',
        textClass: 'text-[#4F46E5]',
        dotColor: '#4F46E5',
      };
    case 'LIVE_DOCKER_ML':
      return {
        tag,
        label: 'Live Docker ML',
        shortLabel: 'LIVE_DOCKER_ML',
        textClass: 'text-[#4F46E5]',
        dotColor: '#4F46E5',
      };
    case 'LIVE_DOCKER_OPS':
      return {
        tag,
        label: 'Live Docker Ops',
        shortLabel: 'LIVE_DOCKER_OPS',
        textClass: 'text-[#0F766E]',
        dotColor: '#0F766E',
      };
    case 'CAUSAL_SYNTHETIC':
    default:
      return {
        tag: 'CAUSAL_SYNTHETIC',
        label: 'Causal Synthetic',
        shortLabel: 'CAUSAL_SYNTHETIC',
        textClass: 'text-[#D97706]',
        dotColor: '#D97706',
      };
  }
}

export function formatSignedPoints(pts: number, isVeto = false): string {
  if (isVeto) return 'VETO';
  const rounded = Number(pts || 0);
  if (Math.abs(rounded) < 0.05) return '0.0 pts';
  return `${rounded > 0 ? '+' : ''}${rounded.toFixed(1)} pts`;
}

export function formatSignedNumber(val: number, decimals = 1, suffix = ''): string {
  const num = Number(val || 0);
  const absFixed = Math.abs(num).toFixed(decimals);
  if (Math.abs(num) < Math.pow(10, -decimals) / 2) {
    return `0${decimals > 0 ? '.' + '0'.repeat(decimals) : ''}${suffix}`;
  }
  return `${num > 0 ? '+' : '-'}${absFixed}${suffix}`;
}

export function formatAgeLabel(ageMinutes: number): string {
  const mins = Math.max(0, Math.round(ageMinutes));
  if (mins < 1) return 'Just now';
  if (mins < 60) return `${mins}m ago`;
  const hrs = Math.floor(mins / 60);
  const rem = mins % 60;
  return rem > 0 ? `${hrs}h ${rem}m ago` : `${hrs}h ago`;
}

export function computeWaterfallBarWidthPct(
  item: Pick<PillarWaterfallItem, 'winner_delta_pts' | 'is_veto'>,
  maxAbsPts: number
): number {
  if (item.is_veto) return 100;
  const denom = Math.max(8, maxAbsPts);
  const pct = (Math.abs(item.winner_delta_pts) / denom) * 100;
  return Math.min(100, Math.max(pct > 0 ? 6 : 0, Math.round(pct)));
}

export function filterStreamEvents(
  events: readonly StreamSignalEvent[],
  sourceTagFilter: 'ALL' | SignalSourceTag,
  searchQuery: string
): StreamSignalEvent[] {
  const needle = searchQuery.trim().toLowerCase();
  return events.filter((ev) => {
    if (sourceTagFilter !== 'ALL' && ev.source_tag !== sourceTagFilter) {
      return false;
    }
    if (!needle) return true;
    const haystack = [
      ev.connector_name,
      ev.kafka_topic,
      ev.signal_pillar,
      ev.pillar_label,
      ev.headline_summary,
      ev.target_section,
      humanizeCode(ev.target_section),
      ev.data_source,
      ev.source_tag,
    ]
      .join(' ')
      .toLowerCase();
    return haystack.includes(needle);
  });
}

export function summarizeSourceTagCounts(
  events: readonly StreamSignalEvent[]
): Record<'ALL' | SignalSourceTag, number> {
  const counts: Record<'ALL' | SignalSourceTag, number> = {
    ALL: events.length,
    LIVE_WEB: 0,
    CALENDAR_GEO: 0,
    LIVE_DOCKER_ML: 0,
    LIVE_DOCKER_OPS: 0,
    CAUSAL_SYNTHETIC: 0,
  };
  for (const ev of events) {
    if (ev.source_tag in counts) {
      counts[ev.source_tag] += 1;
    }
  }
  return counts;
}

export interface ConclusionDiffSummary {
  statusLabel: string;
  tone: 'neutral' | 'shifted' | 'veto';
  winnerTransition: string;
  scoreDeltaText: string;
  liftDeltaText: string;
  budgetDeltaText: string;
}

export function formatConclusionDiffSummary(diff: ConclusionDiff): ConclusionDiffSummary {
  const baseName = humanizeCode(diff.baseline_winner_section);
  const curName = humanizeCode(diff.current_winner_section);
  const winnerTransition = diff.winner_changed ? `${baseName} → ${curName}` : `${curName} (Held #1)`;

  const tone: 'neutral' | 'shifted' | 'veto' = diff.circuit_breaker_triggered
    ? 'veto'
    : diff.has_active_overrides
    ? 'shifted'
    : 'neutral';

  const statusLabel = diff.circuit_breaker_triggered
    ? 'Circuit Breaker Pivot Active'
    : diff.winner_changed
    ? 'Live Signal Flipped Winning Section'
    : diff.has_active_overrides
    ? 'Active Signal Override Applied'
    : 'Live Baseline Conclusion';

  return {
    statusLabel,
    tone,
    winnerTransition,
    scoreDeltaText: formatSignedNumber(diff.score_delta, 1, ' pts'),
    liftDeltaText: formatSignedNumber(diff.demand_lift_delta_pct, 1, '%'),
    budgetDeltaText: formatSignedNumber(diff.budget_multiplier_delta, 2, 'x'),
  };
}
