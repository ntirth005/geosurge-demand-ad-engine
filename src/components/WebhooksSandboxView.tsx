import React, { useState } from 'react';
import { explainWebhookEvent, formatInr, toIstTimestamp } from '../lib/geosurgeLogic.ts';
import type { SandboxCampaign, WebhookAuditItem } from '../lib/types.ts';
import { StatusText } from './StatusText.tsx';

interface WebhooksSandboxViewProps {
  totalLogs: number;
  logs: WebhookAuditItem[];
  campaigns: SandboxCampaign[];
  actionFilter: string;
  statusFilter: string;
  onChangeActionFilter: (action: string) => void;
  onChangeStatusFilter: (status: string) => void;
  onReplayWebhook: (logId: string) => Promise<void>;
}

export const WebhooksSandboxView: React.FC<WebhooksSandboxViewProps> = ({
  totalLogs,
  logs,
  campaigns,
  actionFilter,
  statusFilter,
  onChangeActionFilter,
  onChangeStatusFilter,
  onReplayWebhook,
}) => {
  const [selectedLogId, setSelectedLogId] = useState<string>('');
  const [campaignFilter, setCampaignFilter] = useState<'ALL' | 'BOOSTED' | 'META' | 'GOOGLE'>('ALL');
  const [replayingId, setReplayingId] = useState<string | null>(null);

  const deliveredCnt = logs.filter((i) => i.delivery_status === 'DELIVERED').length;
  const ctrlCnt = logs.filter((i) => i.action === 'SUPPRESSED_CONTROL').length;
  const otherSuppCnt = logs.filter(
    (i) => i.delivery_status === 'SUPPRESSED' && i.action !== 'SUPPRESSED_CONTROL'
  ).length;

  const inspectedLog = logs.find((l) => l.log_id === selectedLogId) ?? logs[0] ?? null;

  const boostedCampaignCount = campaigns.filter((c) => c.current_multiplier > 1.0).length;
  const filteredCampaigns = campaigns.filter((c) => {
    if (campaignFilter === 'BOOSTED') return c.current_multiplier > 1.0;
    if (campaignFilter === 'META') return c.platform === 'META';
    if (campaignFilter === 'GOOGLE') return c.platform === 'GOOGLE';
    return true;
  });

  const handleReplay = async (logId: string) => {
    setReplayingId(logId);
    try {
      await onReplayWebhook(logId);
    } finally {
      setReplayingId(null);
    }
  };

  return (
    <div className="flex flex-col gap-7">
      {/* 1. HMAC Webhook & Suppression Audit Trail */}
      <section className="bg-surface border border-border rounded-[10px] p-6 sm:px-7 sm:py-6">
        <div className="flex flex-wrap items-baseline justify-between gap-4 pb-5 border-b border-border">
          <div>
            <h1 className="text-[22px] font-bold tracking-[-0.02em] text-ink m-0">
              Webhook Audit Trail &amp; Ad Sandbox Inspector
            </h1>
            <p className="text-[13.5px] text-ink-muted mt-1 mb-0">
              Signed HMAC-SHA256 outbound dispatches, anti-duplicate Idempotency-Keys, and Guardrail #8 Control suppressions.
            </p>
          </div>

          <div className="flex flex-wrap items-center gap-2.5">
            <select
              aria-label="Filter Webhook Action"
              value={actionFilter}
              onChange={(e) => onChangeActionFilter(e.target.value)}
              className="px-3 py-1.5 text-[13px] rounded-[6px] border border-border-strong bg-surface text-ink"
            >
              <option value="ALL">All Actions</option>
              <option value="BOOST_START">BOOST_START</option>
              <option value="BOOST_RESET">BOOST_RESET</option>
              <option value="SUPPRESSED_CONTROL">SUPPRESSED_CONTROL</option>
              <option value="SUPPRESSED_SUPPLY_CONSTRAINED">SUPPRESSED_SUPPLY_CONSTRAINED</option>
              <option value="SUPPRESSED_BUDGET_CAP">SUPPRESSED_BUDGET_CAP</option>
              <option value="SHADOW_SIMULATED">SHADOW_SIMULATED</option>
              <option value="APPROVAL_PENDING">APPROVAL_PENDING</option>
            </select>
            <select
              aria-label="Filter Delivery Status"
              value={statusFilter}
              onChange={(e) => onChangeStatusFilter(e.target.value)}
              className="px-3 py-1.5 text-[13px] rounded-[6px] border border-border-strong bg-surface text-ink"
            >
              <option value="ALL">All Statuses</option>
              <option value="DELIVERED">DELIVERED</option>
              <option value="SUPPRESSED">SUPPRESSED</option>
              <option value="PENDING">PENDING</option>
              <option value="FAILED">FAILED</option>
            </select>
          </div>
        </div>

        {/* 4-Column Audit Metrics */}
        <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-5 py-5 border-b border-border">
          <div className="flex flex-col gap-0.5">
            <span className="text-[12.5px] font-medium text-ink-muted">Matching Audit Events</span>
            <span className="font-mono text-[22px] font-semibold text-ink tabular-nums">{totalLogs}</span>
            <span className="text-[12.5px] text-ink-muted">Showing latest {logs.length} records</span>
          </div>
          <div className="flex flex-col gap-0.5">
            <span className="text-[12.5px] font-medium text-ink-muted">Delivered Webhooks</span>
            <span className="font-mono text-[22px] font-semibold text-ok tabular-nums">{deliveredCnt}</span>
            <span className="text-[12.5px] text-ink-muted">HMAC-SHA256 verified HTTP 200</span>
          </div>
          <div className="flex flex-col gap-0.5">
            <span className="text-[12.5px] font-medium text-ink-muted">Control Blocks (Guardrail #8)</span>
            <span className="font-mono text-[22px] font-semibold text-danger tabular-nums">{ctrlCnt}</span>
            <span className="text-[12.5px] text-ink-muted">0.00% outbound leakage enforced</span>
          </div>
          <div className="flex flex-col gap-0.5">
            <span className="text-[12.5px] font-medium text-ink-muted">Supply / Cap / Approval Holds</span>
            <span className="font-mono text-[22px] font-semibold text-warn tabular-nums">{otherSuppCnt}</span>
            <span className="text-[12.5px] text-ink-muted">Protected before media spend</span>
          </div>
        </div>

        {/* Audit Table */}
        <div className="pt-5">
          <div className="overflow-x-auto border border-border rounded-[6px] mb-5">
            <table className="w-full border-collapse text-[13px] bg-surface">
              <thead>
                <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                  <th className="py-2.5 px-3 text-left">Time (IST)</th>
                  <th className="py-2.5 px-3 text-left">Pin</th>
                  <th className="py-2.5 px-3 text-left">Cohort</th>
                  <th className="py-2.5 px-3 text-left">Platform</th>
                  <th className="py-2.5 px-3 text-left">Action</th>
                  <th className="py-2.5 px-3 text-right">Score</th>
                  <th className="py-2.5 px-3 text-right">Mult</th>
                  <th className="py-2.5 px-3 text-left">Delivery</th>
                  <th className="py-2.5 px-3 text-right">Latency</th>
                </tr>
              </thead>
              <tbody>
                {logs.length ? (
                  logs.slice(0, 25).map((item) => {
                    const isSel = inspectedLog?.log_id === item.log_id;
                    return (
                      <tr
                        key={item.log_id}
                        onClick={() => setSelectedLogId(item.log_id)}
                        className={`border-b border-border last:border-b-0 cursor-pointer ${
                          isSel ? 'bg-accent-tint/60' : 'hover:bg-[#fafbfd]'
                        }`}
                      >
                        <td className="py-2.5 px-3 font-mono text-xs whitespace-nowrap">
                          {toIstTimestamp(item.created_at_utc)}
                        </td>
                        <td className="py-2.5 px-3 font-mono text-xs font-semibold text-ink">
                          {item.city_id} {item.pin_code}
                        </td>
                        <td className="py-2.5 px-3">
                          <StatusText value={item.cohort} />
                        </td>
                        <td className="py-2.5 px-3 font-mono text-xs">{item.platform}</td>
                        <td className="py-2.5 px-3">
                          <StatusText value={item.action} />
                        </td>
                        <td className="py-2.5 px-3 text-right font-mono text-[12.5px] tabular-nums">
                          {item.spike_score.toFixed(1)}
                        </td>
                        <td className="py-2.5 px-3 text-right font-mono text-[12.5px] tabular-nums">
                          {item.applied_multiplier.toFixed(2)}x
                        </td>
                        <td className="py-2.5 px-3">
                          <StatusText value={item.delivery_status} />
                        </td>
                        <td className="py-2.5 px-3 text-right font-mono text-xs tabular-nums text-ink-muted">
                          {item.latency_ms !== null ? `${item.latency_ms}ms` : '—'}
                        </td>
                      </tr>
                    );
                  })
                ) : (
                  <tr>
                    <td colSpan={9} className="py-6 text-center text-ink-muted">
                      No webhook audit entries match the selected filters.
                    </td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>

          {/* Payload & HMAC Inspector Drawer */}
          {inspectedLog && (
            <div className="bg-surface-subtle rounded-[6px] p-4 border border-border">
              <div className="flex flex-wrap items-center justify-between gap-3 mb-2">
                <h2 className="text-[14.5px] font-bold text-ink m-0">
                  Selected Event Payload &amp; HMAC-SHA256 Verification
                </h2>
                {(inspectedLog.action === 'BOOST_START' || inspectedLog.action === 'BOOST_RESET') && (
                  <button
                    type="button"
                    disabled={replayingId === inspectedLog.log_id}
                    onClick={() => handleReplay(inspectedLog.log_id)}
                    className="px-3 py-1.5 text-xs font-medium text-ink-secondary bg-surface border border-border-strong hover:bg-surface-subtle rounded-[6px] cursor-pointer"
                  >
                    {replayingId === inspectedLog.log_id ? 'Replaying…' : 'Replay Webhook'}
                  </button>
                )}
              </div>
              <p className="text-[13px] text-ink-secondary mt-0 mb-3">{explainWebhookEvent(inspectedLog)}</p>
              <div className="grid grid-cols-1 md:grid-cols-2 gap-2 text-xs font-mono text-ink-secondary mb-3">
                <div className="truncate">
                  <strong className="text-ink">Idempotency-Key:</strong> {inspectedLog.idempotency_key}
                </div>
                <div className="truncate">
                  <strong className="text-ink">X-GeoSurge-Signature:</strong>{' '}
                  {inspectedLog.hmac_signature || 'N/A (no outbound HTTP call sent)'}
                </div>
              </div>
              <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
                <div>
                  <div className="text-xs font-semibold text-ink-muted mb-1">Outbound Request Payload</div>
                  <pre className="m-0 p-3 bg-surface border border-border rounded-[6px] font-mono text-[11.5px] overflow-x-auto max-h-48">
                    {JSON.stringify(inspectedLog.request_payload, null, 2)}
                  </pre>
                </div>
                <div>
                  <div className="text-xs font-semibold text-ink-muted mb-1">Response / Spillover Context</div>
                  <pre className="m-0 p-3 bg-surface border border-border rounded-[6px] font-mono text-[11.5px] overflow-x-auto max-h-48">
                    {JSON.stringify(inspectedLog.response_body ?? {}, null, 2)}
                  </pre>
                </div>
              </div>
            </div>
          )}
        </div>
      </section>

      {/* 2. Live Ad Sandbox Campaign State */}
      <section className="bg-surface border border-border rounded-[10px] p-6 sm:px-7 sm:py-6">
        <div className="flex flex-wrap items-baseline justify-between gap-4 mb-4">
          <div>
            <h2 className="text-[18px] font-bold tracking-[-0.02em] text-ink m-0">
              Live Ad Sandbox Campaigns (Meta v27.0 &amp; Google Ads v26)
            </h2>
            <p className="text-[13px] text-ink-muted mt-1 mb-0">
              {boostedCampaignCount} of {campaigns.length} ad sets currently carry an active surge multiplier (&gt;1.0x).
              Control pins remain locked at 1.00x (0% change).
            </p>
          </div>
          <div className="inline-flex gap-1 p-1 bg-surface-subtle rounded-[8px]">
            {(
              [
                ['ALL', `All (${campaigns.length})`],
                ['BOOSTED', `Boosted (${boostedCampaignCount})`],
                ['META', 'Meta v27'],
                ['GOOGLE', 'Google v26'],
              ] as const
            ).map(([k, label]) => (
              <button
                key={k}
                type="button"
                onClick={() => setCampaignFilter(k)}
                className={`px-3 py-1.5 text-xs font-semibold rounded-[6px] whitespace-nowrap cursor-pointer ${
                  campaignFilter === k ? 'bg-surface text-accent shadow-xs' : 'text-ink-secondary hover:text-ink'
                }`}
              >
                {label}
              </button>
            ))}
          </div>
        </div>

        <div className="overflow-x-auto border border-border rounded-[6px]">
          <table className="w-full border-collapse text-[13px] bg-surface">
            <thead>
              <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                <th className="py-2.5 px-3 text-left">Campaign Key</th>
                <th className="py-2.5 px-3 text-left">Ad Set ID</th>
                <th className="py-2.5 px-3 text-left">SKU Theme</th>
                <th className="py-2.5 px-3 text-right">Base Budget</th>
                <th className="py-2.5 px-3 text-right">Current Budget</th>
                <th className="py-2.5 px-3 text-right">Change</th>
                <th className="py-2.5 px-3 text-right">Mult</th>
                <th className="py-2.5 px-3 text-left">HMAC Verified</th>
              </tr>
            </thead>
            <tbody>
              {filteredCampaigns.slice(0, 30).map((c) => {
                const baseInr = c.base_budget_paise / 100;
                const currInr = c.current_budget_paise / 100;
                const pct = ((currInr - baseInr) / Math.max(1, baseInr)) * 100;
                return (
                  <tr key={c.campaign_key} className="border-b border-border last:border-b-0 hover:bg-[#fafbfd]">
                    <td className="py-2.5 px-3 font-mono text-xs font-semibold text-ink">{c.campaign_key}</td>
                    <td className="py-2.5 px-3 font-mono text-xs text-ink-secondary">{c.external_adset_id}</td>
                    <td className="py-2.5 px-3 font-mono text-xs">{c.sku_theme}</td>
                    <td className="py-2.5 px-3 text-right font-mono text-[12.5px] tabular-nums">{formatInr(baseInr)}</td>
                    <td className="py-2.5 px-3 text-right font-mono text-[12.5px] font-semibold tabular-nums">
                      {formatInr(currInr)}
                    </td>
                    <td
                      className={`py-2.5 px-3 text-right font-mono text-[12.5px] tabular-nums ${
                        pct > 0 ? 'text-ok font-semibold' : 'text-ink-muted'
                      }`}
                    >
                      {pct > 0 ? `+${pct.toFixed(0)}%` : '0%'}
                    </td>
                    <td className="py-2.5 px-3 text-right font-mono text-[12.5px] tabular-nums">
                      {c.current_multiplier.toFixed(2)}x
                    </td>
                    <td className="py-2.5 px-3">
                      <StatusText
                        value={c.last_signature_verified ? 'DELIVERED' : 'MUTED'}
                        label={c.last_signature_verified ? 'Verified' : 'Baseline'}
                      />
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </section>
    </div>
  );
};
