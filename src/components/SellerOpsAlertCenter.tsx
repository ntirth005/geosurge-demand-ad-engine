import React, { useEffect, useMemo, useState } from 'react';
import {
  buildSellerOpsAlerts,
  humanizeCode,
  toIstTimestamp,
  type PortfolioRollupSummary,
} from '../lib/geosurgeLogic.ts';
import type { LaunchedCampaign, PinAssortmentResponse, PinHeatmapRow } from '../lib/types.ts';
import { StatusText } from './StatusText.tsx';

interface SellerOpsAlertCenterProps {
  detail: PinAssortmentResponse;
  rollup: PortfolioRollupSummary;
  pinOpsRow: PinHeatmapRow | null;
  launchedCampaign: LaunchedCampaign | null;
  onLaunchOrPause: (action: 'LAUNCH' | 'PAUSE', variant: 'A' | 'B') => Promise<void>;
  onOpenApprovals: () => void;
  launching: boolean;
}

interface SimulationStep {
  step: number;
  label: string;
  detail: string;
  status: 'done' | 'active' | 'pending';
}

export const SellerOpsAlertCenter: React.FC<SellerOpsAlertCenterProps> = ({
  detail,
  rollup,
  pinOpsRow,
  launchedCampaign,
  onLaunchOrPause,
  onOpenApprovals,
  launching,
}) => {
  const [selectedTab, setSelectedTab] = useState<'growth_slack' | 'ops_whatsapp' | 'owner_digest'>('growth_slack');
  const [simRunning, setSimRunning] = useState(false);
  const [simStepIdx, setSimStepIdx] = useState<number>(-1);
  const [dispatchCount, setDispatchCount] = useState<number>(0);

  const plan = detail.strategic_plan;
  const brief = plan?.ad_brief;

  useEffect(() => {
    setSimRunning(false);
    setSimStepIdx(-1);
  }, [detail.pin_code]);

  const alerts = useMemo(
    () => buildSellerOpsAlerts(detail, rollup, pinOpsRow),
    [detail, rollup, pinOpsRow]
  );

  const activeAlert = alerts.find((a) => a.alertId === selectedTab) ?? alerts[0];

  if (!brief) return null;

  const isControl = brief.cohort === 'CONTROL' || brief.verdict === 'HOLD_CONTROL_COHORT';
  const isBlocked = isControl || brief.verdict === 'RESTOCK_FIRST';
  const isLive = launchedCampaign?.status === 'LIVE';

  const realScore = Number(brief.real_signal_score ?? brief.composite_score ?? 0);
  const liftPct = Number(brief.expected_demand_lift_pct ?? 0);
  const budgetMult = Number(brief.recommended_budget_multiplier ?? 1.0);
  const stockBufferPct = Number(brief.stock_buffer_pct ?? 0);

  const runAlertSimulation = () => {
    setSimRunning(true);
    setSimStepIdx(0);
    setDispatchCount((c) => c + 1);
    setTimeout(() => setSimStepIdx(1), 300);
    setTimeout(() => setSimStepIdx(2), 650);
    setTimeout(() => {
      setSimStepIdx(3);
      setSimRunning(false);
    }, 1000);
  };

  const simSteps: SimulationStep[] = [
    {
      step: 1,
      label: 'Live External Signals Evaluated',
      detail: `${detail.zone_name} (${detail.pin_code}) scored ${realScore.toFixed(1)}/100 for ${humanizeCode(brief.primary_category)} (+${liftPct.toFixed(0)}% est. demand lift).`,
      status: simStepIdx >= 0 ? 'done' : 'pending',
    },
    {
      step: 2,
      label: 'Dark-Store Capacity & Holdout Checks',
      detail: isControl
        ? 'Control Holdout verified — paid boost locked at 1.00x; store stock buffer alert still active.'
        : `Treatment cohort clear · Store load ${Math.round(pinOpsRow?.live_capacity_utilization_pct ?? 64)}% · Recommended stock buffer +${stockBufferPct}%.`,
      status: simStepIdx >= 1 ? 'done' : simStepIdx === 0 ? 'active' : 'pending',
    },
    {
      step: 3,
      label: `Alert Routed to ${activeAlert.recipientRole}`,
      detail: `Delivered via ${activeAlert.channelName} with section multiplier (${budgetMult.toFixed(2)}x) and signal provenance.`,
      status: simStepIdx >= 2 ? 'done' : simStepIdx === 1 ? 'active' : 'pending',
    },
    {
      step: 4,
      label: 'Decision Ready & Audit Logged',
      detail: activeAlert.recommendedAction,
      status: simStepIdx >= 3 ? 'done' : simStepIdx === 2 ? 'active' : 'pending',
    },
  ];

  const severityColor =
    activeAlert.severity === 'locked'
      ? 'text-danger'
      : activeAlert.severity === 'warn'
      ? 'text-warn'
      : activeAlert.severity === 'action'
      ? 'text-accent'
      : 'text-ok';

  return (
    <section
      id="seller-alerts"
      aria-label="Live Seller and Ops Notification Center"
      className="scroll-mt-20 bg-surface border border-border rounded-[10px] p-6 sm:px-7 sm:py-6"
    >
      {/* Header Row */}
      <div className="flex flex-wrap items-start justify-between gap-4 pb-5 border-b border-border">
        <div>
          <div className="flex flex-wrap items-center gap-2 text-xs font-semibold text-ink-muted mb-1">
            <span>Internal Team Routing &amp; Action Dispatch</span>
            <span aria-hidden="true">·</span>
            {isLive ? (
              <span className="text-ok font-bold">
                Live Boost Active ({budgetMult.toFixed(2)}x on {humanizeCode(brief.primary_category)})
              </span>
            ) : isControl ? (
              <span className="text-danger font-bold">Control Holdout — Paid Boost Locked</span>
            ) : (
              <span>Slack · WhatsApp Ops · Owner Digest</span>
            )}
          </div>
          <h2 className="text-[19px] font-bold tracking-[-0.02em] text-ink m-0">
            Live Seller &amp; Ops Notification Center
          </h2>
          <p className="text-[13.5px] text-ink-muted mt-1 mb-0">
            Preview the exact section-level alerts sent to Growth, Store Operations, and Leadership for {detail.zone_name}, then approve &amp; dispatch live webhooks.
          </p>
        </div>

        {/* Simulate + Approve & Launch */}
        <div className="flex flex-wrap items-center gap-2.5">
          <button
            type="button"
            disabled={simRunning}
            onClick={runAlertSimulation}
            className="px-3.5 py-2 text-[13px] font-medium text-ink-secondary bg-surface border border-border-strong hover:bg-surface-subtle hover:text-ink rounded-[6px] whitespace-nowrap shrink-0 cursor-pointer disabled:opacity-50"
          >
            {simRunning ? 'Routing Alert…' : 'Simulate Alert Dispatch'}
          </button>

          {isLive ? (
            <button
              type="button"
              disabled={launching}
              onClick={() => onLaunchOrPause('PAUSE', 'A')}
              className="px-4 py-2 text-[13px] font-semibold text-danger bg-danger-tint border border-[#fecaca] hover:bg-[#fee2e2] rounded-[6px] whitespace-nowrap shrink-0 cursor-pointer disabled:opacity-50"
            >
              {launching ? 'Pausing…' : 'Pause Live Campaign'}
            </button>
          ) : (
            <button
              type="button"
              disabled={launching || isBlocked}
              onClick={() => onLaunchOrPause('LAUNCH', 'A')}
              className="px-4 py-2 text-[13px] font-semibold text-white bg-accent hover:bg-accent-hover rounded-[6px] whitespace-nowrap shrink-0 cursor-pointer disabled:opacity-45 disabled:cursor-not-allowed"
            >
              {launching
                ? 'Dispatching…'
                : isControl
                ? 'Locked (Control Pin)'
                : isBlocked
                ? 'Blocked (Live OOS)'
                : 'Approve & Launch Live'}
            </button>
          )}
        </div>
      </div>

      {/* Stakeholder Tabs + Split Dispatch Canvas */}
      <div className="grid grid-cols-1 lg:grid-cols-[1.25fr_1fr] gap-7 pt-5">
        {/* Left: Authentic Seller & Ops Alert Preview */}
        <div className="flex flex-col gap-4">
          <div
            className="flex flex-wrap gap-1.5"
            role="tablist"
            aria-label="Seller and Ops Notification Channels"
          >
            {alerts.map((alert) => {
              const active = alert.alertId === selectedTab;
              return (
                <button
                  key={alert.alertId}
                  type="button"
                  role="tab"
                  aria-selected={active}
                  onClick={() => setSelectedTab(alert.alertId)}
                  className={`px-3.5 py-2 text-[12.5px] font-semibold rounded-[6px] border transition-colors cursor-pointer whitespace-nowrap ${
                    active
                      ? 'bg-accent-tint text-accent border-[#bfdbfe]'
                      : 'bg-surface text-ink-secondary border-border hover:bg-surface-subtle hover:text-ink'
                  }`}
                >
                  {alert.tabLabel}
                </button>
              );
            })}
          </div>

          {/* Stakeholder Alert Card */}
          <div className="bg-[#f4f6fa] border border-border rounded-[10px] p-5 flex flex-col gap-3.5">
            <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-ink-muted font-mono">
              <span>{activeAlert.channelName}</span>
              <span>To: {activeAlert.recipientRole}</span>
            </div>

            <div className="bg-surface border border-border rounded-[8px] p-4.5 shadow-xs">
              <div className="flex flex-wrap items-center justify-between gap-2 pb-2.5 mb-3 border-b border-border">
                <span className="text-xs font-bold text-ink">GeoSurge Alert Bot</span>
                <span className={`text-xs font-semibold ${severityColor}`}>
                  {activeAlert.severityLabel}
                </span>
              </div>

              <div className="text-[14.5px] font-bold text-ink leading-snug mb-2">
                {activeAlert.subject}
              </div>

              <p className="text-[13px] text-ink-secondary leading-relaxed mb-3.5">
                {activeAlert.summary}
              </p>

              <ul className="list-none m-0 p-0 flex flex-col gap-2 text-[12.5px] text-ink-secondary pb-3.5 border-b border-border">
                {activeAlert.bulletPoints.map((pt, idx) => (
                  <li key={idx} className="flex items-start gap-2">
                    <span className="font-mono text-ink-muted select-none">·</span>
                    <span>{pt}</span>
                  </li>
                ))}
              </ul>

              {/* Store & Stock Alert: Real Upcoming 7–30d Calendar Catalysts */}
              {activeAlert.alertId === 'ops_whatsapp' &&
                activeAlert.upcomingCatalysts &&
                activeAlert.upcomingCatalysts.length > 0 && (
                  <div className="pt-3">
                    <div className="text-[11.5px] font-semibold text-ink-muted uppercase tracking-[0.04em] mb-2">
                      Upcoming 7–30d Demand Catalysts (Stock Buffer Watch)
                    </div>
                    <div className="flex flex-col gap-1.5">
                      {activeAlert.upcomingCatalysts.map((ev) => (
                        <div
                          key={`${ev.title}-${ev.startDate}`}
                          className="flex flex-wrap items-center justify-between gap-2 px-3 py-2 rounded-[6px] bg-surface-subtle text-xs"
                        >
                          <span>
                            <strong className="text-ink">{ev.title}</strong> · {ev.sectionLabel}
                          </span>
                          <span className="font-mono text-ink-secondary tabular-nums">
                            T+{ev.daysAway}d ({ev.startDate}) ·{' '}
                            <strong className="text-warn">+{ev.bufferPct}% buffer</strong>
                          </span>
                        </div>
                      ))}
                    </div>
                  </div>
                )}

              {/* Owner Digest: Top 3 Real-Signal Surging Zones + Pending Approvals Shortcut */}
              {activeAlert.alertId === 'owner_digest' &&
                activeAlert.topZones &&
                activeAlert.topZones.length > 0 && (
                  <div className="pt-3">
                    <div className="text-[11.5px] font-semibold text-ink-muted uppercase tracking-[0.04em] mb-2">
                      Top 3 Surging Zones Today (Real External Signals)
                    </div>
                    <div className="flex flex-col gap-1.5">
                      {activeAlert.topZones.map((z) => (
                        <div
                          key={z.zoneLabel}
                          className="flex flex-wrap items-center justify-between gap-2 px-3 py-2 rounded-[6px] bg-surface-subtle text-xs"
                        >
                          <span>
                            <strong className="text-ink">{z.zoneLabel}</strong> · {z.categoryLabel}
                          </span>
                          <span className="font-mono tabular-nums text-ink-secondary">
                            Score {z.signalScore.toFixed(1)} ·{' '}
                            <strong className="text-ok">+{z.liftPct.toFixed(0)}% lift</strong> ·{' '}
                            <strong className="text-ink">{z.budgetMult.toFixed(2)}x</strong>
                          </span>
                        </div>
                      ))}
                    </div>
                    {rollup.pendingApprovalsCount > 0 && (
                      <div className="mt-3">
                        <button
                          type="button"
                          onClick={onOpenApprovals}
                          className="px-3 py-1.5 text-xs font-semibold text-warn bg-warn-tint border border-[#fde68a] hover:bg-[#fef3c7] rounded-[6px] cursor-pointer"
                        >
                          Open {rollup.pendingApprovalsCount} Pending Approval
                          {rollup.pendingApprovalsCount === 1 ? '' : 's'} →
                        </button>
                      </div>
                    )}
                  </div>
                )}

              <div className="mt-3 pt-2.5 border-t border-border text-xs font-medium text-ink">
                Next Step: <span className="text-ink-secondary font-normal">{activeAlert.recommendedAction}</span>
              </div>
            </div>
          </div>
        </div>

        {/* Right: Live Campaign Dispatch Status + 4-Step Alert Routing Trace */}
        <div className="flex flex-col gap-4">
          {/* Live Dispatch Status Card */}
          <div className="border border-border rounded-[8px] p-4 bg-surface-subtle">
            <div className="flex items-center justify-between gap-2 mb-2">
              <span className="text-[13px] font-bold text-ink">Live Ad Dispatch Status</span>
              <StatusText
                value={isLive ? 'LIVE' : isControl ? 'HOLD_CONTROL_COHORT' : 'READY'}
                label={isLive ? 'Live Now' : isControl ? 'Holdout Locked' : 'Awaiting Approval'}
              />
            </div>
            {isLive && launchedCampaign ? (
              <div className="text-[12.5px] text-ink-secondary flex flex-col gap-1.5">
                <div>
                  Launched at{' '}
                  <strong className="text-ink font-mono">{toIstTimestamp(launchedCampaign.launched_at_utc)}</strong>
                </div>
                <div>
                  Boosted Section:{' '}
                  <strong className="text-ink">{humanizeCode(launchedCampaign.primary_category)}</strong>
                </div>
                <div className="font-mono tabular-nums text-ink">
                  Multiplier: {budgetMult.toFixed(2)}x · Est. Lift: +{liftPct.toFixed(0)}% · Channels:{' '}
                  {launchedCampaign.channels.length}
                </div>
                <div className="text-xs text-ok font-medium">
                  Signed Meta &amp; Google budget multiplier webhooks recorded in Webhooks &amp; Sandbox.
                </div>
              </div>
            ) : isControl ? (
              <p className="text-[12.5px] text-ink-secondary m-0 leading-relaxed">
                This pin code is an active <strong>Control Holdout</strong> zone. Paid ad multipliers stay strictly locked
                at 1.00x to protect Welch&apos;s t-test iROAS measurement, while store stock buffer alerts remain active.
              </p>
            ) : (
              <p className="text-[12.5px] text-ink-secondary m-0 leading-relaxed">
                No paid multiplier dispatched yet for {detail.zone_name}. Click <strong>Simulate Alert Dispatch</strong> to
                test internal routing, or <strong>Approve &amp; Launch Live</strong> to push the {budgetMult.toFixed(2)}x
                section boost to Meta &amp; Google webhooks.
              </p>
            )}
          </div>

          {/* 4-Step Internal Alert & Guardrail Execution Trace */}
          <div className="border border-border rounded-[8px] p-4 bg-surface">
            <div className="flex items-center justify-between gap-2 mb-3">
              <span className="text-[13px] font-bold text-ink">Internal Alert &amp; Guardrail Trace</span>
              <span className="font-mono text-xs text-ink-muted tabular-nums">
                {dispatchCount > 0 ? `Run #${dispatchCount}` : 'Idle'}
              </span>
            </div>
            <ol className="list-none m-0 p-0 flex flex-col gap-3">
              {simSteps.map((s) => (
                <li key={s.step} className="flex items-start gap-2.5 text-[12.5px]">
                  <span
                    className={`font-mono text-xs font-bold mt-0.5 tabular-nums shrink-0 ${
                      s.status === 'done'
                        ? 'text-ok'
                        : s.status === 'active'
                        ? 'text-accent'
                        : 'text-ink-muted'
                    }`}
                  >
                    0{s.step}.
                  </span>
                  <div className="min-w-0">
                    <div
                      className={`font-semibold ${
                        s.status === 'pending' ? 'text-ink-muted' : 'text-ink'
                      }`}
                    >
                      {s.label}
                    </div>
                    <div className="text-xs text-ink-muted leading-snug mt-0.5">{s.detail}</div>
                  </div>
                </li>
              ))}
            </ol>
          </div>
        </div>
      </div>
    </section>
  );
};
