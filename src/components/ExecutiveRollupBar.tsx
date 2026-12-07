import React, { useState } from 'react';
import { humanizeCode, type PortfolioRollupSummary } from '../lib/geosurgeLogic.ts';
import { StatusText } from './StatusText.tsx';

interface ExecutiveRollupBarProps {
  rollup: PortfolioRollupSummary;
  selectedPinCode: string;
  onSelectPin: (pinCode: string) => void;
  onOpenApprovals: () => void;
}

export const ExecutiveRollupBar: React.FC<ExecutiveRollupBarProps> = ({
  rollup,
  selectedPinCode,
  onSelectPin,
  onOpenApprovals,
}) => {
  const [expanded, setExpanded] = useState(false);

  if (rollup.totalPins === 0) return null;

  return (
    <section
      aria-label="Daily Portfolio Executive Rollup"
      className="bg-surface border border-border rounded-[10px] px-6 py-5 sm:px-7"
    >
      <div className="flex flex-wrap items-center justify-between gap-4 pb-4 border-b border-border">
        <div>
          <div className="flex flex-wrap items-center gap-2 text-xs font-semibold text-ink-muted mb-1">
            <span>Morning Real-Signal Rollup</span>
            <span aria-hidden="true">·</span>
            <span>{rollup.totalPins} Monitored Pin Codes</span>
            <span aria-hidden="true">·</span>
            <span className="text-ok font-semibold">100% Live External Signals</span>
            {rollup.supplyStressedPins > 0 && (
              <>
                <span aria-hidden="true">·</span>
                <span className="text-warn font-semibold">
                  {rollup.supplyStressedPins} Dark Store{rollup.supplyStressedPins === 1 ? '' : 's'} Capacity-Protected
                </span>
              </>
            )}
          </div>
          <h2 className="text-[17px] font-bold tracking-[-0.02em] text-ink m-0">
            Live Section Demand Across Monitored Zones
          </h2>
        </div>

        <div className="flex flex-wrap items-center gap-2.5">
          {rollup.pendingApprovalsCount > 0 && (
            <button
              type="button"
              onClick={onOpenApprovals}
              className="px-3 py-1.5 text-[12.5px] font-semibold text-warn bg-warn-tint border border-[#fde68a] hover:bg-[#fef3c7] rounded-[6px] whitespace-nowrap shrink-0 cursor-pointer"
            >
              Review {rollup.pendingApprovalsCount} Pending Approval{rollup.pendingApprovalsCount === 1 ? '' : 's'}
            </button>
          )}
          <button
            type="button"
            onClick={() => setExpanded((prev) => !prev)}
            aria-expanded={expanded}
            className="px-3.5 py-1.5 text-[12.5px] font-medium text-ink-secondary bg-surface border border-border-strong hover:bg-surface-subtle hover:text-ink rounded-[6px] whitespace-nowrap shrink-0 cursor-pointer"
          >
            {expanded ? 'Hide All Pins' : `Compare All ${rollup.totalPins} Pins`}
          </button>
        </div>
      </div>

      {/* 4-Column 100% Real-Signal Portfolio Metrics */}
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-5 pt-4">
        <div className="flex flex-col gap-0.5">
          <span className="text-[12px] font-medium text-ink-muted">Zones Eligible to Boost</span>
          <div className="flex items-baseline gap-2">
            <span className="font-mono text-[20px] font-semibold text-ink tabular-nums">
              {rollup.launchReadyPins} / {rollup.totalPins}
            </span>
            {rollup.liveLaunchedPins > 0 && (
              <span className="font-mono text-xs font-semibold text-ok tabular-nums">
                ({rollup.liveLaunchedPins} Live)
              </span>
            )}
          </div>
          <span className="text-[12px] text-ink-muted">
            {rollup.controlHoldoutPins} Control holdout · {rollup.blockedPins} stockout paused
          </span>
        </div>

        <div className="flex flex-col gap-0.5">
          <span className="text-[12px] font-medium text-ink-muted">Avg Predicted Demand Lift</span>
          <span className="font-mono text-[20px] font-semibold text-ok tabular-nums">
            +{rollup.avgDemandLiftPct.toFixed(1)}%
          </span>
          <span className="text-[12px] text-ink-muted font-mono tabular-nums">
            Avg signal score {rollup.avgRealSignalScore.toFixed(1)} / 100
          </span>
        </div>

        <div className="flex flex-col gap-0.5">
          <span className="text-[12px] font-medium text-ink-muted">Avg Recommended Budget Shift</span>
          <span className="font-mono text-[20px] font-semibold text-ink tabular-nums">
            {rollup.avgBudgetMultiplier.toFixed(2)}x
          </span>
          <span className="text-[12px] text-ink-muted">Relative multiplier on your baseline spend</span>
        </div>

        <div className="flex flex-col gap-0.5">
          <span className="text-[12px] font-medium text-ink-muted">Top Surging Section Today</span>
          <span className="text-[16px] font-bold text-ink leading-snug truncate" title={humanizeCode(rollup.topSurgingSection)}>
            {humanizeCode(rollup.topSurgingSection)}
          </span>
          <span className="text-[12px] text-ink-muted">
            Leads {rollup.topSurgingSectionCount} of {rollup.launchReadyPins} active Treatment zones
          </span>
        </div>
      </div>

      {/* Expandable 30-Pin Real-Signal Comparison Table */}
      {expanded && (
        <div className="mt-5 pt-4 border-t border-border">
          <div className="flex flex-wrap items-baseline justify-between gap-3 mb-2.5">
            <h3 className="text-[13.5px] font-bold text-ink m-0">
              All Monitored Zones Ranked by Real External Signal Score
            </h3>
            <span className="text-xs text-ink-muted">Click any zone to open its Section Brief &amp; Team Alerts</span>
          </div>
          <div className="overflow-x-auto max-h-[300px] overflow-y-auto border border-border rounded-[6px]">
            <table className="w-full border-collapse text-[12.5px] bg-surface">
              <thead className="sticky top-0 z-10">
                <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                  <th className="py-2 px-3 text-left">Zone &amp; Pin</th>
                  <th className="py-2 px-3 text-left">Cohort</th>
                  <th className="py-2 px-3 text-left">Top Section (Real Signals)</th>
                  <th className="py-2 px-3 text-right">Signal Score</th>
                  <th className="py-2 px-3 text-right">Est. Lift</th>
                  <th className="py-2 px-3 text-right">Budget Shift</th>
                  <th className="py-2 px-3 text-left">Decision</th>
                  <th className="py-2 px-3 text-right">Action</th>
                </tr>
              </thead>
              <tbody>
                {rollup.topOpportunities.map((row) => {
                  const isSelected = row.pin_code === selectedPinCode;
                  return (
                    <tr
                      key={row.pin_code}
                      className={`border-b border-border last:border-b-0 ${
                        isSelected ? 'bg-accent-tint/60' : 'hover:bg-[#fafbfd]'
                      }`}
                    >
                      <td className="py-2 px-3 font-semibold text-ink whitespace-nowrap">
                        {row.zone_name}{' '}
                        <span className="font-mono text-xs text-ink-muted">
                          ({row.pin_code} · {row.city_id})
                        </span>
                      </td>
                      <td className="py-2 px-3">
                        <StatusText value={row.cohort} label={row.cohort === 'CONTROL' ? 'Holdout' : 'Treatment'} />
                      </td>
                      <td className="py-2 px-3 text-ink-secondary font-medium">
                        {humanizeCode(row.primary_category)}
                      </td>
                      <td className="py-2 px-3 text-right font-mono font-semibold tabular-nums text-ink">
                        {row.real_signal_score.toFixed(1)}
                      </td>
                      <td className="py-2 px-3 text-right font-mono font-semibold tabular-nums text-ok">
                        +{row.expected_demand_lift_pct.toFixed(0)}%
                      </td>
                      <td className="py-2 px-3 text-right font-mono tabular-nums text-ink-secondary">
                        {row.cohort === 'CONTROL' ? '1.00x (Lock)' : `${row.recommended_budget_multiplier.toFixed(2)}x`}
                      </td>
                      <td className="py-2 px-3">
                        {row.is_live ? (
                          <StatusText value="LIVE" label="Live Now" />
                        ) : (
                          <StatusText
                            value={row.verdict}
                            label={
                              row.verdict === 'HOLD_CONTROL_COHORT'
                                ? 'Holdout (No Boost)'
                                : row.verdict === 'RESTOCK_FIRST'
                                ? 'Paused (Live OOS)'
                                : row.recommended_budget_multiplier > 1.05
                                ? 'Boost Section'
                                : 'Maintain Baseline'
                            }
                          />
                        )}
                      </td>
                      <td className="py-2 px-3 text-right">
                        <button
                          type="button"
                          onClick={() => onSelectPin(row.pin_code)}
                          aria-label={`Inspect ${row.zone_name} (${row.pin_code})`}
                          className="px-2.5 py-1 text-xs font-semibold text-accent hover:underline bg-transparent border-0 cursor-pointer whitespace-nowrap"
                        >
                          {isSelected ? 'Viewing' : 'Inspect'}
                        </button>
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        </div>
      )}
    </section>
  );
};
