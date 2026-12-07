import React, { useState } from 'react';
import { formatInr, humanizeCode, toIstTimestamp, validateHysteresisThresholds } from '../lib/geosurgeLogic.ts';
import type {
  AdRule,
  AdRuleCreatePayload,
  CityFilter,
  DriverFilter,
  ExecutionMode,
  PendingBoostApproval,
  PlatformScope,
  RuleEvaluateSummary,
} from '../lib/types.ts';
import { StatusText } from './StatusText.tsx';

interface RulesApprovalsViewProps {
  rules: AdRule[];
  approvals: PendingBoostApproval[];
  onEvaluateRules: () => Promise<RuleEvaluateSummary>;
  onCreateRule: (payload: AdRuleCreatePayload) => Promise<void>;
  onToggleRule: (rule: AdRule) => Promise<void>;
  onDeleteRule: (ruleId: string) => Promise<void>;
  onDecideApproval: (approvalId: string, decision: 'APPROVE' | 'REJECT') => Promise<void>;
}

const HysteresisDeadbandSvg: React.FC<{ trigger: number; reset: number }> = ({ trigger, reset }) => {
  const width = 520;
  const height = 230;
  const padL = 42;
  const padR = 16;
  const padT = 16;
  const padB = 28;
  const innerW = width - padL - padR;
  const innerH = height - padT - padB;
  const yOf = (score: number) => padT + ((100 - score) / 100) * innerH;
  const xOf = (idx: number, total: number) => padL + (idx / (total - 1)) * innerW;

  const sampleScores = [
    42,
    58,
    71,
    Math.min(98, trigger + 6),
    Math.min(99, trigger + 11),
    (trigger + reset) / 2,
    Math.min(95, reset + 2),
    Math.max(5, reset - 6),
    48,
    52,
    65,
    70,
    50,
  ];
  const points = sampleScores.map((s, i) => `${xOf(i, sampleScores.length)},${yOf(s)}`).join(' ');

  return (
    <div className="border border-border rounded-[6px] bg-surface p-3">
      <div className="text-xs font-semibold text-ink-secondary mb-2">
        Hysteresis Deadband Anti-Flapping Preview (0–100 Score)
      </div>
      <svg viewBox={`0 0 ${width} ${height}`} className="w-full h-[220px] block" role="img" aria-label="Hysteresis deadband threshold diagram">
        {/* BOOST_ACTIVE zone */}
        <rect x={padL} y={padT} width={innerW} height={yOf(trigger) - padT} fill="#fef2f2" />
        {/* Deadband zone */}
        <rect x={padL} y={yOf(trigger)} width={innerW} height={Math.max(0, yOf(reset) - yOf(trigger))} fill="#fffbeb" />
        {/* IDLE zone */}
        <rect x={padL} y={yOf(reset)} width={innerW} height={yOf(0) - yOf(reset)} fill="#f0fdf4" />

        {/* Y axis labels */}
        {[0, 25, 50, 75, 100].map((tick) => (
          <g key={tick}>
            <line x1={padL} y1={yOf(tick)} x2={width - padR} y2={yOf(tick)} stroke="#e3e7ee" strokeDasharray="2 3" />
            <text x={padL - 8} y={yOf(tick) + 4} textAnchor="end" fontSize="10" fontFamily="JetBrains Mono, monospace" fill="#64748b">
              {tick}
            </text>
          </g>
        ))}

        {/* Threshold lines */}
        <line x1={padL} y1={yOf(trigger)} x2={width - padR} y2={yOf(trigger)} stroke="#b91c1c" strokeWidth={1.5} strokeDasharray="5 4" />
        <text x={width - padR - 4} y={yOf(trigger) - 5} textAnchor="end" fontSize="10.5" fontFamily="JetBrains Mono, monospace" fill="#b91c1c" fontWeight={600}>
          Trigger ({trigger})
        </text>

        <line x1={padL} y1={yOf(reset)} x2={width - padR} y2={yOf(reset)} stroke="#15803d" strokeWidth={1.5} strokeDasharray="5 4" />
        <text x={width - padR - 4} y={yOf(reset) + 12} textAnchor="end" fontSize="10.5" fontFamily="JetBrains Mono, monospace" fill="#15803d" fontWeight={600}>
          Reset ({reset})
        </text>

        <text x={padL + 8} y={padT + 14} fontSize="10" fill="#b91c1c" fontWeight={600}>
          BOOST_ACTIVE
        </text>
        <text x={padL + 8} y={(yOf(trigger) + yOf(reset)) / 2 + 3} fontSize="10" fill="#b45309" fontWeight={600}>
          Hold Deadband ({Math.max(0, trigger - reset)} pt)
        </text>
        <text x={padL + 8} y={yOf(0) - 8} fontSize="10" fill="#15803d" fontWeight={600}>
          RESET / IDLE
        </text>

        {/* Trajectory */}
        <polyline fill="none" stroke="#0f4c81" strokeWidth={2.5} points={points} />
        {sampleScores.map((s, i) => (
          <circle key={i} cx={xOf(i, sampleScores.length)} cy={yOf(s)} r={3.5} fill="#0f4c81" />
        ))}

        {/* X axis labels */}
        {[0, 3, 6, 9, 12].map((hr) => (
          <text
            key={hr}
            x={xOf(hr, sampleScores.length)}
            y={height - 8}
            textAnchor="middle"
            fontSize="10"
            fontFamily="JetBrains Mono, monospace"
            fill="#64748b"
          >
            T+{hr}h
          </text>
        ))}
      </svg>
    </div>
  );
};

export const RulesApprovalsView: React.FC<RulesApprovalsViewProps> = ({
  rules,
  approvals,
  onEvaluateRules,
  onCreateRule,
  onToggleRule,
  onDeleteRule,
  onDecideApproval,
}) => {
  const [evaluating, setEvaluating] = useState(false);
  const [evalSummary, setEvalSummary] = useState<RuleEvaluateSummary | null>(null);
  const [actionError, setActionError] = useState<string>('');
  const [actionSuccess, setActionSuccess] = useState<string>('');

  // Form state
  const [name, setName] = useState('Monsoon Coffee Boost');
  const [cityScope, setCityScope] = useState<CityFilter>('ALL');
  const [pinCodeRaw, setPinCodeRaw] = useState('');
  const [platform, setPlatform] = useState<PlatformScope>('BOTH');
  const [driverFilter, setDriverFilter] = useState<DriverFilter>('RAIN');
  const [execMode, setExecMode] = useState<ExecutionMode>('AUTONOMOUS');
  const [skuTheme, setSkuTheme] = useState('HOT_BEVERAGES_RAINWEAR');
  const [triggerThreshold, setTriggerThreshold] = useState(75);
  const [resetThreshold, setResetThreshold] = useState(60);
  const [maxMultiplier, setMaxMultiplier] = useState(2.0);
  const [cooldownMinutes, setCooldownMinutes] = useState(120);
  const [ttlMinutes, setTtlMinutes] = useState(15);
  const [priority, setPriority] = useState(40);
  const [submitting, setSubmitting] = useState(false);

  const handleEvaluate = async () => {
    setEvaluating(true);
    setActionError('');
    setActionSuccess('');
    try {
      const summary = await onEvaluateRules();
      setEvalSummary(summary);
    } catch (err) {
      setActionError(err instanceof Error ? err.message : 'Rule evaluation failed.');
    } finally {
      setEvaluating(false);
    }
  };

  const handleCreate = async (e: React.FormEvent) => {
    e.preventDefault();
    setActionError('');
    setActionSuccess('');
    if (name.trim().length < 3) {
      setActionError('Rule Name must be at least 3 characters.');
      return;
    }
    const cleanPin = pinCodeRaw.trim();
    if (cleanPin && !/^\d{6}$/.test(cleanPin)) {
      setActionError('Pin Code must be a valid 6-digit Indian pin code or left blank.');
      return;
    }
    const err = validateHysteresisThresholds(triggerThreshold, resetThreshold);
    if (err) {
      setActionError(err);
      return;
    }

    setSubmitting(true);
    try {
      await onCreateRule({
        name: name.trim(),
        city_id: cityScope,
        pin_code: cleanPin || null,
        platform,
        driver_filter: driverFilter,
        target_sku_theme: skuTheme.trim() || 'GENERAL_SURGE',
        execution_mode: execMode,
        approval_ttl_minutes: ttlMinutes,
        trigger_threshold: triggerThreshold,
        reset_threshold: resetThreshold,
        cooldown_minutes: cooldownMinutes,
        max_multiplier: maxMultiplier,
        priority,
        is_enabled: true,
      });
      setActionSuccess(`Created hysteresis rule "${name.trim()}".`);
    } catch (createErr) {
      setActionError(createErr instanceof Error ? createErr.message : 'Failed to create rule.');
    } finally {
      setSubmitting(false);
    }
  };

  const handleToggle = async (rule: AdRule) => {
    setActionError('');
    setActionSuccess('');
    try {
      await onToggleRule(rule);
    } catch (err) {
      setActionError(err instanceof Error ? err.message : 'Failed to update rule.');
    }
  };

  const handleDelete = async (ruleId: string) => {
    setActionError('');
    setActionSuccess('');
    try {
      await onDeleteRule(ruleId);
    } catch (err) {
      setActionError(err instanceof Error ? err.message : 'Failed to delete rule.');
    }
  };

  const handleDecision = async (appr: PendingBoostApproval, decision: 'APPROVE' | 'REJECT') => {
    setActionError('');
    setActionSuccess('');
    try {
      await onDecideApproval(appr.approval_id, decision);
      setActionSuccess(
        decision === 'APPROVE'
          ? `Approved boost for ${appr.zone_name} (${appr.pin_code}) at ${appr.proposed_multiplier.toFixed(2)}x.`
          : `Rejected boost for ${appr.zone_name} (${appr.pin_code}).`
      );
    } catch (err) {
      setActionError(err instanceof Error ? err.message : 'Approval action failed.');
    }
  };

  return (
    <div className="flex flex-col gap-7">
      {/* 1. Rule Builder & Deadband Preview */}
      <section className="bg-surface border border-border rounded-[10px] p-6 sm:px-7 sm:py-6">
        <div className="flex flex-wrap items-center justify-between gap-4 pb-5 border-b border-border">
          <div>
            <h1 className="text-[22px] font-bold tracking-[-0.02em] text-ink m-0">
              Automated Budget Rules &amp; Approval Queue
            </h1>
            <p className="text-[13.5px] text-ink-muted mt-1 mb-0">
              Set demand trigger thresholds, cooldown buffers to prevent ad flapping, and human sign-off rules.
            </p>
          </div>
          <button
            type="button"
            disabled={evaluating}
            onClick={handleEvaluate}
            className="px-4 py-2 text-[13px] font-semibold text-white bg-accent hover:bg-accent-hover rounded-[6px] whitespace-nowrap shrink-0 cursor-pointer disabled:opacity-50"
          >
            {evaluating ? 'Evaluating 30 Pins…' : 'Evaluate Rules Now'}
          </button>
        </div>

        {actionError && (
          <div role="alert" className="mt-4 px-4 py-3 rounded-[6px] border border-[#fecaca] bg-danger-tint text-danger text-[13.5px]">
            {actionError}
          </div>
        )}
        {actionSuccess && (
          <div role="status" className="mt-4 px-4 py-3 rounded-[6px] border border-[#bbf7d0] bg-ok-tint text-ok text-[13.5px]">
            {actionSuccess}
          </div>
        )}
        {evalSummary && (
          <div className="mt-4 px-4 py-3 rounded-[6px] bg-surface-subtle border border-border text-[13px] text-ink-secondary font-mono tabular-nums">
            Evaluated <strong className="text-ink">{evalSummary.evaluated_pins} pins</strong> ·{' '}
            <strong className="text-ok">{evalSummary.boosts_started} started</strong> ·{' '}
            <strong className="text-warn">{evalSummary.boosts_reset} reset</strong> ·{' '}
            <strong className="text-accent">{evalSummary.approvals_queued} approvals queued</strong> ·{' '}
            <strong className="text-danger">{evalSummary.suppressed_control} Control blocked</strong> ·{' '}
            <strong>{evalSummary.suppressed_supply} Supply blocked</strong> ·{' '}
            <strong>{evalSummary.suppressed_budget} Cap blocked</strong>
          </div>
        )}

        <div className="grid grid-cols-1 lg:grid-cols-[1.15fr_1fr] gap-8 pt-5">
          <form onSubmit={handleCreate} className="flex flex-col gap-3.5" aria-label="Create Hysteresis Rule Form">
            <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
              <label className="flex flex-col gap-1 text-xs font-semibold text-ink-secondary">
                Rule Name
                <input
                  type="text"
                  value={name}
                  onChange={(e) => setName(e.target.value)}
                  required
                  className="px-3 py-2 text-[13px] font-normal text-ink bg-surface border border-border-strong rounded-[6px]"
                />
              </label>
              <label className="flex flex-col gap-1 text-xs font-semibold text-ink-secondary">
                Target SKU Theme
                <input
                  type="text"
                  value={skuTheme}
                  onChange={(e) => setSkuTheme(e.target.value)}
                  required
                  className="px-3 py-2 text-[13px] font-mono text-ink bg-surface border border-border-strong rounded-[6px]"
                />
              </label>
            </div>

            <div className="grid grid-cols-2 sm:grid-cols-3 gap-3">
              <label className="flex flex-col gap-1 text-xs font-semibold text-ink-secondary">
                City Scope
                <select
                  value={cityScope}
                  onChange={(e) => setCityScope(e.target.value as CityFilter)}
                  className="px-2.5 py-2 text-[13px] font-normal text-ink bg-surface border border-border-strong rounded-[6px]"
                >
                  <option value="ALL">ALL</option>
                  <option value="BLR">BLR</option>
                  <option value="BOM">BOM</option>
                  <option value="DEL">DEL</option>
                </select>
              </label>
              <label className="flex flex-col gap-1 text-xs font-semibold text-ink-secondary">
                Pin (optional)
                <input
                  type="text"
                  placeholder="400050"
                  value={pinCodeRaw}
                  onChange={(e) => setPinCodeRaw(e.target.value)}
                  className="px-2.5 py-2 text-[13px] font-mono text-ink bg-surface border border-border-strong rounded-[6px]"
                />
              </label>
              <label className="flex flex-col gap-1 text-xs font-semibold text-ink-secondary">
                Platform
                <select
                  value={platform}
                  onChange={(e) => setPlatform(e.target.value as PlatformScope)}
                  className="px-2.5 py-2 text-[13px] font-normal text-ink bg-surface border border-border-strong rounded-[6px]"
                >
                  <option value="BOTH">BOTH</option>
                  <option value="META">META</option>
                  <option value="GOOGLE">GOOGLE</option>
                </select>
              </label>
              <label className="flex flex-col gap-1 text-xs font-semibold text-ink-secondary">
                Driver
                <select
                  value={driverFilter}
                  onChange={(e) => setDriverFilter(e.target.value as DriverFilter)}
                  className="px-2.5 py-2 text-[13px] font-normal text-ink bg-surface border border-border-strong rounded-[6px]"
                >
                  <option value="ANY">ANY</option>
                  <option value="RAIN">RAIN</option>
                  <option value="HEAT">HEAT</option>
                  <option value="AQI">AQI</option>
                  <option value="EVENT">EVENT</option>
                </select>
              </label>
              <label className="flex flex-col gap-1 text-xs font-semibold text-ink-secondary col-span-2">
                Execution Mode
                <select
                  value={execMode}
                  onChange={(e) => setExecMode(e.target.value as ExecutionMode)}
                  className="px-2.5 py-2 text-[13px] font-normal text-ink bg-surface border border-border-strong rounded-[6px]"
                >
                  <option value="AUTONOMOUS">AUTONOMOUS</option>
                  <option value="APPROVAL_REQUIRED">APPROVAL_REQUIRED</option>
                  <option value="SHADOW">SHADOW</option>
                </select>
              </label>
            </div>

            <div className="grid grid-cols-1 sm:grid-cols-2 gap-4 bg-surface-subtle rounded-[6px] p-3.5">
              <label className="flex flex-col gap-1 text-xs font-semibold text-ink-secondary">
                <span className="flex justify-between">
                  <span>Trigger Threshold</span>
                  <span className="font-mono text-ink tabular-nums">{triggerThreshold}</span>
                </span>
                <input
                  type="range"
                  min={40}
                  max={99}
                  step={1}
                  value={triggerThreshold}
                  onChange={(e) => setTriggerThreshold(Number(e.target.value))}
                />
              </label>
              <label className="flex flex-col gap-1 text-xs font-semibold text-ink-secondary">
                <span className="flex justify-between">
                  <span>Reset Threshold</span>
                  <span className="font-mono text-ink tabular-nums">{resetThreshold}</span>
                </span>
                <input
                  type="range"
                  min={10}
                  max={89}
                  step={1}
                  value={resetThreshold}
                  onChange={(e) => setResetThreshold(Number(e.target.value))}
                />
              </label>
            </div>

            <div className="grid grid-cols-2 sm:grid-cols-4 gap-3">
              <label className="flex flex-col gap-1 text-xs font-semibold text-ink-secondary">
                Max Mult ({maxMultiplier.toFixed(2)}x)
                <input
                  type="number"
                  min={1.05}
                  max={2.5}
                  step={0.05}
                  value={maxMultiplier}
                  onChange={(e) => setMaxMultiplier(Number(e.target.value))}
                  className="px-2.5 py-1.5 text-[13px] font-mono text-ink bg-surface border border-border-strong rounded-[6px]"
                />
              </label>
              <label className="flex flex-col gap-1 text-xs font-semibold text-ink-secondary">
                Cooldown (m)
                <input
                  type="number"
                  min={15}
                  max={1440}
                  step={15}
                  value={cooldownMinutes}
                  onChange={(e) => setCooldownMinutes(Number(e.target.value))}
                  className="px-2.5 py-1.5 text-[13px] font-mono text-ink bg-surface border border-border-strong rounded-[6px]"
                />
              </label>
              <label className="flex flex-col gap-1 text-xs font-semibold text-ink-secondary">
                Approval TTL (m)
                <input
                  type="number"
                  min={5}
                  max={60}
                  step={5}
                  value={ttlMinutes}
                  onChange={(e) => setTtlMinutes(Number(e.target.value))}
                  className="px-2.5 py-1.5 text-[13px] font-mono text-ink bg-surface border border-border-strong rounded-[6px]"
                />
              </label>
              <label className="flex flex-col gap-1 text-xs font-semibold text-ink-secondary">
                Priority
                <input
                  type="number"
                  min={1}
                  max={100}
                  step={1}
                  value={priority}
                  onChange={(e) => setPriority(Number(e.target.value))}
                  className="px-2.5 py-1.5 text-[13px] font-mono text-ink bg-surface border border-border-strong rounded-[6px]"
                />
              </label>
            </div>

            <div className="pt-1">
              <button
                type="submit"
                disabled={submitting}
                className="px-4 py-2 text-[13px] font-semibold text-white bg-accent hover:bg-accent-hover rounded-[6px] whitespace-nowrap cursor-pointer disabled:opacity-50"
              >
                {submitting ? 'Creating…' : 'Create Hysteresis Rule'}
              </button>
            </div>
          </form>

          <div className="flex flex-col gap-3">
            <HysteresisDeadbandSvg trigger={triggerThreshold} reset={resetThreshold} />
            <p className="text-[12.5px] text-ink-muted m-0">
              Boost activates when Spike Score reaches <strong className="text-ink">{triggerThreshold}+</strong>, holds
              steady across the <strong className="text-ink">{resetThreshold}–{triggerThreshold}</strong> deadband, and
              resets only below <strong className="text-ink">{resetThreshold}</strong> before entering a{' '}
              <strong className="text-ink">{cooldownMinutes}m</strong> cooldown. Control pins and overloaded dark stores
              (&gt;=85% util or &gt;35m ETA) are always protected.
            </p>
          </div>
        </div>
      </section>

      {/* 2. Pending Boost Approvals Queue */}
      <section className="bg-surface border border-border rounded-[10px] p-6 sm:px-7 sm:py-6">
        <div className="mb-4">
          <h2 className="text-[18px] font-bold tracking-[-0.02em] text-ink m-0">
            Pending Boost Approvals ({approvals.length})
          </h2>
          <p className="text-[13px] text-ink-muted mt-1 mb-0">
            Rules set to Approval Required pause here for manager sign-off before dispatching live budgets to Meta &amp; Google.
          </p>
        </div>

        {approvals.length === 0 ? (
          <div className="px-4 py-6 bg-surface-subtle rounded-[6px] text-[13.5px] text-ink-muted text-center">
            No pending boost approvals right now. Create an Approval Required rule or run Evaluate Rules Now.
          </div>
        ) : (
          <div className="overflow-x-auto border border-border rounded-[6px]">
            <table className="w-full border-collapse text-[13px] bg-surface">
              <thead>
                <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                  <th className="py-2.5 px-3 text-left">Metro &amp; Pin</th>
                  <th className="py-2.5 px-3 text-left">Driver &amp; Theme</th>
                  <th className="py-2.5 px-3 text-right">Spike Score</th>
                  <th className="py-2.5 px-3 text-right">Multiplier</th>
                  <th className="py-2.5 px-3 text-right">Est. Hourly Spend</th>
                  <th className="py-2.5 px-3 text-left">Expires (IST)</th>
                  <th className="py-2.5 px-3 text-right">Decision</th>
                </tr>
              </thead>
              <tbody>
                {approvals.map((appr) => (
                  <tr key={appr.approval_id} className="border-b border-border last:border-b-0 hover:bg-[#fafbfd]">
                    <td className="py-2.5 px-3">
                      <div className="font-semibold text-ink">
                        {appr.zone_name} ({appr.pin_code})
                      </div>
                      <div className="font-mono text-xs text-ink-muted">
                        {appr.city_id} · {appr.platform}
                      </div>
                    </td>
                    <td className="py-2.5 px-3">
                      <div className="text-ink-secondary">{appr.primary_driver}</div>
                      <div className="text-xs text-ink-muted">{humanizeCode(appr.sku_theme)}</div>
                    </td>
                    <td className="py-2.5 px-3 text-right font-mono text-[12.5px] font-semibold tabular-nums">
                      {appr.spike_score.toFixed(1)}
                    </td>
                    <td className="py-2.5 px-3 text-right font-mono text-[12.5px] tabular-nums">
                      {appr.proposed_multiplier.toFixed(2)}x
                    </td>
                    <td className="py-2.5 px-3 text-right font-mono text-[12.5px] tabular-nums">
                      {formatInr(appr.projected_hourly_spend_inr)}
                    </td>
                    <td className="py-2.5 px-3 font-mono text-xs whitespace-nowrap">
                      {toIstTimestamp(appr.expires_at_utc)}
                    </td>
                    <td className="py-2.5 px-3 text-right whitespace-nowrap">
                      <div className="inline-flex gap-2">
                        <button
                          type="button"
                          onClick={() => handleDecision(appr, 'APPROVE')}
                          aria-label={`Approve boost for ${appr.pin_code}`}
                          className="px-3 py-1.5 text-xs font-semibold text-white bg-accent hover:bg-accent-hover rounded-[6px] cursor-pointer"
                        >
                          Approve
                        </button>
                        <button
                          type="button"
                          onClick={() => handleDecision(appr, 'REJECT')}
                          aria-label={`Reject boost for ${appr.pin_code}`}
                          className="px-3 py-1.5 text-xs font-medium text-ink-secondary bg-surface border border-border-strong hover:bg-surface-subtle rounded-[6px] cursor-pointer"
                        >
                          Reject
                        </button>
                      </div>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>

      {/* 3. Configured Rules Table */}
      <section className="bg-surface border border-border rounded-[10px] p-6 sm:px-7 sm:py-6">
        <div className="mb-4">
          <h2 className="text-[18px] font-bold tracking-[-0.02em] text-ink m-0">
            Automated Surge Rules ({rules.length})
          </h2>
          <p className="text-[13px] text-ink-muted mt-1 mb-0">
            Ordered by execution priority. Active rules currently holding boosted pins cannot be disabled or deleted.
          </p>
        </div>

        <div className="overflow-x-auto border border-border rounded-[6px]">
          <table className="w-full border-collapse text-[13px] bg-surface">
            <thead>
              <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                <th className="py-2.5 px-3 text-left">Rule &amp; Plain-English Logic</th>
                <th className="py-2.5 px-3 text-left">Scope &amp; Driver</th>
                <th className="py-2.5 px-3 text-left">Mode</th>
                <th className="py-2.5 px-3 text-right">Trigger / Reset</th>
                <th className="py-2.5 px-3 text-right">Max Mult</th>
                <th className="py-2.5 px-3 text-left">Status</th>
                <th className="py-2.5 px-3 text-right">Actions</th>
              </tr>
            </thead>
            <tbody>
              {rules.map((rule) => (
                <tr key={rule.rule_id} className="border-b border-border last:border-b-0 hover:bg-[#fafbfd]">
                  <td className="py-2.5 px-3">
                    <div className="font-semibold text-ink">{rule.name}</div>
                    <div className="text-xs text-ink-muted mt-0.5">
                      When {humanizeCode(rule.driver_filter)} hits {rule.trigger_threshold}+, boost{' '}
                      {humanizeCode(rule.platform)} up to {rule.max_multiplier.toFixed(2)}x (
                      {humanizeCode(rule.target_sku_theme)}) until below {rule.reset_threshold} ({rule.cooldown_minutes}m
                      cooldown).
                    </div>
                  </td>
                  <td className="py-2.5 px-3 text-xs">
                    <div className="font-mono">
                      {rule.city_id} / {rule.pin_code || 'ALL'}
                    </div>
                    <div className="text-ink-muted">{humanizeCode(rule.driver_filter)}</div>
                  </td>
                  <td className="py-2.5 px-3">
                    <StatusText value={rule.execution_mode} />
                  </td>
                  <td className="py-2.5 px-3 text-right font-mono text-[12.5px] tabular-nums whitespace-nowrap">
                    &gt;={rule.trigger_threshold} / &lt;{rule.reset_threshold}
                  </td>
                  <td className="py-2.5 px-3 text-right font-mono text-[12.5px] tabular-nums">
                    {rule.max_multiplier.toFixed(2)}x
                  </td>
                  <td className="py-2.5 px-3">
                    <StatusText value={rule.is_enabled ? 'READY' : 'MUTED'} label={rule.is_enabled ? 'Enabled' : 'Disabled'} />
                  </td>
                  <td className="py-2.5 px-3 text-right whitespace-nowrap">
                    <div className="inline-flex gap-2">
                      <button
                        type="button"
                        onClick={() => handleToggle(rule)}
                        aria-label={`${rule.is_enabled ? 'Disable' : 'Enable'} ${rule.name}`}
                        className="px-2.5 py-1 text-xs font-medium text-ink-secondary bg-surface border border-border-strong hover:bg-surface-subtle rounded-[6px] cursor-pointer"
                      >
                        {rule.is_enabled ? 'Disable' : 'Enable'}
                      </button>
                      <button
                        type="button"
                        onClick={() => handleDelete(rule.rule_id)}
                        aria-label={`Delete ${rule.name}`}
                        className="px-2.5 py-1 text-xs font-medium text-danger bg-surface border border-border-strong hover:bg-danger-tint rounded-[6px] cursor-pointer"
                      >
                        Delete
                      </button>
                    </div>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>
    </div>
  );
};
