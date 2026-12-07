import React, { useMemo, useState } from 'react';
import {
  computeSellerSalesImpact,
  formatInr,
  humanizeCode,
  type PortfolioRollupSummary,
} from '../lib/geosurgeLogic.ts';
import type { PinAssortmentResponse } from '../lib/types.ts';
import { StatusText } from './StatusText.tsx';

interface SellerImpactSimulatorProps {
  detail: PinAssortmentResponse;
  rollup: PortfolioRollupSummary;
}

export const SellerImpactSimulator: React.FC<SellerImpactSimulatorProps> = ({
  detail,
  rollup,
}) => {
  // Opt-in and collapsed by default so the main experience stays 100% live & real-signal only
  const [open, setOpen] = useState(false);
  const [mode, setMode] = useState<'calculator' | 'synthetic'>('calculator');
  const [sandboxSubtab, setSandboxSubtab] = useState<'pnl' | 'wms' | 'crm'>('pnl');
  const [selectedSkuCat, setSelectedSkuCat] = useState<string>('');

  // Seller-entered store metrics (interactive)
  const [dailyOrders, setDailyOrders] = useState<number>(80);
  const [aovInr, setAovInr] = useState<number>(450);
  const [grossMarginPct, setGrossMarginPct] = useState<number>(28);
  const [fulfillmentInr, setFulfillmentInr] = useState<number>(42);
  const [dailyAdBudgetInr, setDailyAdBudgetInr] = useState<number>(3500);

  const plan = detail.strategic_plan;
  const brief = plan?.ad_brief;
  const recs = detail.recommendations ?? [];
  const sig = detail.signals;
  const ac = plan?.audience_and_competition;

  const liveLiftPct = Number(brief?.expected_demand_lift_pct ?? 20);
  const rawLiveMult = Number(brief?.recommended_budget_multiplier ?? 1.25);
  // If pin is Control holdout, still let the seller test a hypothetical Treatment multiplier in the calculator
  const effectiveCalcMult = brief?.cohort === 'CONTROL' ? Math.max(1.2, Math.round((1 + liveLiftPct / 80) * 100) / 100) : rawLiveMult;

  const impact = useMemo(
    () =>
      computeSellerSalesImpact({
        dailySectionOrders: dailyOrders,
        avgOrderValueInr: aovInr,
        grossMarginPct,
        fulfillmentCostPerOrderInr: fulfillmentInr,
        dailyAdBudgetInr,
        demandLiftPct: liveLiftPct,
        budgetMultiplier: effectiveCalcMult,
      }),
    [dailyOrders, aovInr, grossMarginPct, fulfillmentInr, dailyAdBudgetInr, liveLiftPct, effectiveCalcMult]
  );

  if (!plan || !brief) return null;

  const activeSkuRec =
    recs.find((r) => r.sku_category === (selectedSkuCat || brief.primary_category)) ?? recs[0];
  const pnl = brief.pnl_breakdown;

  return (
    <section
      id="sales-impact-simulator"
      aria-label="Optional Seller Sales Impact and Synthetic Sandbox"
      className="scroll-mt-20 bg-surface border border-border rounded-[10px] p-6 sm:px-7 sm:py-5"
    >
      {/* Collapsed / Header Strip */}
      <div className="flex flex-wrap items-center justify-between gap-4">
        <div className="min-w-0 flex-1">
          <div className="flex flex-wrap items-center gap-2 text-xs font-semibold text-ink-muted mb-1">
            <span>Optional Simulation Layer</span>
            <span aria-hidden="true">·</span>
            <span className="text-accent">Does NOT affect live section ranking</span>
            <span aria-hidden="true">·</span>
            <span>{open ? 'Expanded' : 'Off by Default'}</span>
          </div>
          <h2 className="text-[18px] font-bold tracking-[-0.02em] text-ink m-0">
            Test How This Surge Affects Your Sales (Optional)
          </h2>
          <p className="text-[13px] text-ink-muted mt-1 mb-0 max-w-[82ch]">
            GeoSurge never guesses your product prices or margins. Enter your own section numbers to project daily sales &amp; net profit from {detail.zone_name}&apos;s live +{liveLiftPct.toFixed(0)}% demand lift, or inspect the optional synthetic quick-commerce demo.
          </p>
        </div>

        <button
          type="button"
          aria-expanded={open}
          onClick={() => setOpen((v) => !v)}
          className={`px-4 py-2 text-[13px] font-semibold rounded-[6px] whitespace-nowrap shrink-0 cursor-pointer transition-colors ${
            open
              ? 'bg-surface text-ink-secondary border border-border-strong hover:bg-surface-subtle hover:text-ink'
              : 'bg-accent-tint text-accent border border-[#bfdbfe] hover:bg-[#dbeafe]'
          }`}
        >
          {open ? 'Hide Sales Simulator' : 'Open Sales Impact & Synthetic Demo'}
        </button>
      </div>

      {/* Expanded Opt-In Workspace */}
      {open && (
        <div className="mt-5 pt-5 border-t border-border flex flex-col gap-5">
          {/* Mode Switcher */}
          <div className="flex flex-wrap items-center justify-between gap-3">
            <div className="inline-flex p-1 bg-surface-subtle rounded-[8px]" role="tablist" aria-label="Simulation Mode">
              <button
                type="button"
                role="tab"
                aria-selected={mode === 'calculator'}
                onClick={() => setMode('calculator')}
                className={`px-3.5 py-1.5 text-[13px] font-semibold rounded-[6px] whitespace-nowrap cursor-pointer transition-colors ${
                  mode === 'calculator'
                    ? 'bg-surface text-accent shadow-xs'
                    : 'bg-transparent text-ink-secondary hover:text-ink'
                }`}
              >
                Your Store Numbers Calculator
              </button>
              <button
                type="button"
                role="tab"
                aria-selected={mode === 'synthetic'}
                onClick={() => setMode('synthetic')}
                className={`px-3.5 py-1.5 text-[13px] font-semibold rounded-[6px] whitespace-nowrap cursor-pointer transition-colors ${
                  mode === 'synthetic'
                    ? 'bg-surface text-accent shadow-xs'
                    : 'bg-transparent text-ink-secondary hover:text-ink'
                }`}
              >
                Synthetic Quick-Commerce Demo (Illustrative)
              </button>
            </div>

            <span className="text-xs font-mono text-ink-muted tabular-nums">
              Live Signal Feed: {humanizeCode(brief.primary_category)} · +{liveLiftPct.toFixed(1)}% lift ·{' '}
              {effectiveCalcMult.toFixed(2)}x budget shift
            </span>
          </div>

          {/* MODE A: Interactive Seller Sales Impact Calculator */}
          {mode === 'calculator' && (
            <div className="grid grid-cols-1 lg:grid-cols-[1fr_1.35fr] gap-6">
              {/* Seller Inputs */}
              <div className="bg-surface-subtle border border-border rounded-[8px] p-4.5 flex flex-col gap-3.5">
                <div>
                  <h3 className="text-[14px] font-bold text-ink m-0">
                    Your {humanizeCode(brief.primary_category)} Section Baseline
                  </h3>
                  <p className="text-xs text-ink-muted mt-0.5 mb-0">
                    Adjust to match your actual store economics in {detail.zone_name}.
                  </p>
                </div>

                <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
                  <label className="flex flex-col gap-1 text-xs font-medium text-ink-secondary">
                    <span>Daily Section Orders</span>
                    <input
                      type="number"
                      min={1}
                      max={10000}
                      step={5}
                      value={dailyOrders}
                      onChange={(e) => setDailyOrders(Math.max(1, Number(e.target.value) || 1))}
                      aria-label="Daily Section Orders"
                      className="px-3 py-1.5 rounded-[6px] border border-border-strong bg-surface font-mono text-[13px] text-ink tabular-nums"
                    />
                  </label>

                  <label className="flex flex-col gap-1 text-xs font-medium text-ink-secondary">
                    <span>Avg Order Value (₹)</span>
                    <input
                      type="number"
                      min={50}
                      max={50000}
                      step={25}
                      value={aovInr}
                      onChange={(e) => setAovInr(Math.max(50, Number(e.target.value) || 50))}
                      aria-label="Avg Order Value INR"
                      className="px-3 py-1.5 rounded-[6px] border border-border-strong bg-surface font-mono text-[13px] text-ink tabular-nums"
                    />
                  </label>

                  <label className="flex flex-col gap-1 text-xs font-medium text-ink-secondary">
                    <span>Gross Margin (%)</span>
                    <input
                      type="number"
                      min={2}
                      max={85}
                      step={1}
                      value={grossMarginPct}
                      onChange={(e) => setGrossMarginPct(Math.min(85, Math.max(2, Number(e.target.value) || 2)))}
                      aria-label="Gross Margin Percent"
                      className="px-3 py-1.5 rounded-[6px] border border-border-strong bg-surface font-mono text-[13px] text-ink tabular-nums"
                    />
                  </label>

                  <label className="flex flex-col gap-1 text-xs font-medium text-ink-secondary">
                    <span>Delivery / Fulfillment Cost (₹)</span>
                    <input
                      type="number"
                      min={0}
                      max={1000}
                      step={2}
                      value={fulfillmentInr}
                      onChange={(e) => setFulfillmentInr(Math.max(0, Number(e.target.value) || 0))}
                      aria-label="Fulfillment Cost INR"
                      className="px-3 py-1.5 rounded-[6px] border border-border-strong bg-surface font-mono text-[13px] text-ink tabular-nums"
                    />
                  </label>

                  <label className="flex flex-col gap-1 text-xs font-medium text-ink-secondary sm:col-span-2">
                    <span>Current Daily Ad Budget for This Section (₹)</span>
                    <input
                      type="number"
                      min={0}
                      max={500000}
                      step={250}
                      value={dailyAdBudgetInr}
                      onChange={(e) => setDailyAdBudgetInr(Math.max(0, Number(e.target.value) || 0))}
                      aria-label="Current Daily Ad Budget INR"
                      className="px-3 py-1.5 rounded-[6px] border border-border-strong bg-surface font-mono text-[13px] text-ink tabular-nums"
                    />
                  </label>
                </div>

                {brief.cohort === 'CONTROL' && (
                  <p className="text-[11.5px] text-warn m-0">
                    Note: {detail.zone_name} is currently a Control Holdout pin (locked at 1.00x in live ads). This projection models a hypothetical {effectiveCalcMult.toFixed(2)}x Treatment rollout.
                  </p>
                )}
              </div>

              {/* Projected Outcomes */}
              <div className="border border-border rounded-[8px] p-5 bg-surface flex flex-col justify-between gap-4">
                <div className="flex flex-wrap items-baseline justify-between gap-2 pb-3 border-b border-border">
                  <div>
                    <h3 className="text-[14.5px] font-bold text-ink m-0">
                      Projected Daily Sales Impact — {detail.zone_name}
                    </h3>
                    <span className="text-xs text-ink-muted">
                      Your store numbers × live +{liveLiftPct.toFixed(1)}% section lift &amp; {effectiveCalcMult.toFixed(2)}x ad shift
                    </span>
                  </div>
                  <span className="font-mono text-xs font-semibold text-accent tabular-nums">
                    Break-Even Lift: {impact.breakEvenLiftPct.toFixed(1)}%
                  </span>
                </div>

                <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
                  <div className="bg-surface-subtle rounded-[6px] p-3.5">
                    <div className="text-[11.5px] font-medium text-ink-muted">Projected Daily Orders</div>
                    <div className="font-mono text-[18px] font-semibold text-ink tabular-nums mt-0.5">
                      {impact.baselineDailyOrders} → {impact.surgeDailyOrders}
                    </div>
                    <div className="text-xs font-mono text-ok font-semibold tabular-nums">
                      +{impact.incrementalOrders} incremental orders / day
                    </div>
                  </div>

                  <div className="bg-surface-subtle rounded-[6px] p-3.5">
                    <div className="text-[11.5px] font-medium text-ink-muted">Projected Daily Revenue</div>
                    <div className="font-mono text-[18px] font-semibold text-ink tabular-nums mt-0.5">
                      {formatInr(impact.baselineRevenueInr)} → {formatInr(impact.surgeRevenueInr)}
                    </div>
                    <div className="text-xs font-mono text-ok font-semibold tabular-nums">
                      +{formatInr(impact.incrementalRevenueInr)} incremental sales
                    </div>
                  </div>

                  <div className="bg-surface-subtle rounded-[6px] p-3.5">
                    <div className="text-[11.5px] font-medium text-ink-muted">Recommended Section Ad Spend</div>
                    <div className="font-mono text-[18px] font-semibold text-ink tabular-nums mt-0.5">
                      {formatInr(impact.recommendedAdSpendInr)}
                    </div>
                    <div className="text-xs font-mono text-ink-muted tabular-nums">
                      +{formatInr(impact.incrementalAdSpendInr)} extra spend ({effectiveCalcMult.toFixed(2)}x) ·{' '}
                      <strong className="text-ink">{impact.estimatedIncrementalRoas.toFixed(2)}x iROAS</strong>
                    </div>
                  </div>

                  <div className="bg-surface-subtle rounded-[6px] p-3.5">
                    <div className="text-[11.5px] font-medium text-ink-muted">Est. Incremental Net Profit</div>
                    <div
                      className={`font-mono text-[18px] font-bold tabular-nums mt-0.5 ${
                        impact.estimatedIncrementalNetProfitInr >= 0 ? 'text-ok' : 'text-danger'
                      }`}
                    >
                      {impact.estimatedIncrementalNetProfitInr >= 0 ? '+' : ''}
                      {formatInr(impact.estimatedIncrementalNetProfitInr)} / day
                    </div>
                    <div className="text-xs font-mono text-ink-muted tabular-nums">
                      Contribution {formatInr(impact.netMarginPerOrderInr)}/order after delivery
                    </div>
                  </div>
                </div>

                <div className="px-3.5 py-2.5 rounded-[6px] bg-surface-subtle text-xs font-mono text-ink-secondary tabular-nums">
                  Math: ({impact.incrementalOrders} extra orders × {formatInr(impact.netMarginPerOrderInr)} net margin) −{' '}
                  {formatInr(impact.incrementalAdSpendInr)} extra ad spend ={' '}
                  <strong className={impact.estimatedIncrementalNetProfitInr >= 0 ? 'text-ok' : 'text-danger'}>
                    {impact.estimatedIncrementalNetProfitInr >= 0 ? '+' : ''}
                    {formatInr(impact.estimatedIncrementalNetProfitInr)} net profit/day
                  </strong>
                </div>
              </div>
            </div>
          )}

          {/* MODE B: Optional Synthetic Quick-Commerce Demo Data */}
          {mode === 'synthetic' && (
            <div className="flex flex-col gap-4">
              <div className="px-4 py-3 rounded-[6px] bg-warn-tint border border-[#fde68a] text-[12.5px] text-ink-secondary">
                <strong className="text-warn">Synthetic Quick-Commerce Sandbox (Illustrative Demo Only):</strong> Below is a simulated 39-SKU store model (sample MRP, COGS, WMS counts, CRM cohorts, and simulated 30-pin portfolio totals of {formatInr(rollup.totalDailyBudgetInr)}/day spend and {formatInr(rollup.totalExpectedProfitInr)}/day net profit). None of these simulated numbers alter which section GeoSurge recommends in live mode.
              </div>

              <div className="flex flex-wrap gap-1.5" role="tablist" aria-label="Synthetic Sandbox Views">
                {(
                  [
                    ['pnl', 'Simulated P&L & Unit Economics'],
                    ['wms', 'Simulated 39-SKU WMS & POs'],
                    ['crm', 'Simulated CRM, Baskets & Search'],
                  ] as const
                ).map(([key, label]) => (
                  <button
                    key={key}
                    type="button"
                    role="tab"
                    aria-selected={sandboxSubtab === key}
                    onClick={() => setSandboxSubtab(key)}
                    className={`px-3 py-1.5 text-[12.5px] font-semibold rounded-[6px] border cursor-pointer whitespace-nowrap ${
                      sandboxSubtab === key
                        ? 'bg-accent-tint border-[#b7d3ee] text-accent'
                        : 'bg-surface border-border text-ink-secondary hover:text-ink'
                    }`}
                  >
                    {label}
                  </button>
                ))}
              </div>

              {sandboxSubtab === 'pnl' && (
                <div className="flex flex-col gap-3">
                  {pnl && (
                    <div className="px-4 py-3 rounded-[6px] bg-surface-subtle text-xs font-mono text-ink-secondary tabular-nums">
                      <strong className="font-sans text-ink">Simulated Sample Bundle ({brief.bundle_offer?.title}):</strong>{' '}
                      Offer {formatInr(brief.bundle_offer?.offer_price_inr)} (MRP {formatInr(brief.bundle_offer?.mrp_inr)}) ·
                      Rev {formatInr(pnl.projected_revenue_inr)} − COGS {formatInr(pnl.projected_cogs_inr)} − Promo{' '}
                      {formatInr(pnl.projected_promo_inr)} − Rider {formatInr(pnl.projected_rider_inr)} − Spend{' '}
                      {formatInr(pnl.ad_spend_inr)} = <strong className="text-ok">{formatInr(pnl.net_profit_inr)}</strong>
                    </div>
                  )}
                  <div className="overflow-x-auto border border-border rounded-[6px]">
                    <table className="w-full border-collapse text-[12.5px] bg-surface">
                      <thead>
                        <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                          <th className="py-2 px-3 text-left">Section (Simulated Benchmark)</th>
                          <th className="py-2 px-3 text-right">Sample AOV</th>
                          <th className="py-2 px-3 text-right">Margin</th>
                          <th className="py-2 px-3 text-right">Rider</th>
                          <th className="py-2 px-3 text-right">CAC</th>
                          <th className="py-2 px-3 text-right">Net / Order</th>
                          <th className="py-2 px-3 text-right">Sim iROAS</th>
                          <th className="py-2 px-3 text-left">Sim Ad Fatigue</th>
                        </tr>
                      </thead>
                      <tbody>
                        {(plan.economics_and_fatigue ?? []).map((row) => (
                          <tr key={row.sku_category} className="border-b border-border last:border-b-0">
                            <td className="py-2 px-3 font-semibold text-ink">{humanizeCode(row.sku_category)}</td>
                            <td className="py-2 px-3 text-right font-mono tabular-nums">{formatInr(row.aov_inr)}</td>
                            <td className="py-2 px-3 text-right font-mono tabular-nums">{row.gross_margin_pct.toFixed(1)}%</td>
                            <td className="py-2 px-3 text-right font-mono tabular-nums">{formatInr(row.rider_cost_inr)}</td>
                            <td className="py-2 px-3 text-right font-mono tabular-nums">{formatInr(row.blended_cac_inr)}</td>
                            <td
                              className={`py-2 px-3 text-right font-mono font-semibold tabular-nums ${
                                row.net_contribution_per_order_inr > 0 ? 'text-ok' : 'text-danger'
                              }`}
                            >
                              {formatInr(row.net_contribution_per_order_inr)}
                            </td>
                            <td className="py-2 px-3 text-right font-mono tabular-nums">{row.projected_iroas.toFixed(2)}x</td>
                            <td className="py-2 px-3">
                              <StatusText value={row.fatigue_status} />
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </div>
              )}

              {sandboxSubtab === 'wms' && (
                <div className="flex flex-col gap-4">
                  <div className="overflow-x-auto border border-border rounded-[6px]">
                    <table className="w-full border-collapse text-[12.5px] bg-surface">
                      <thead>
                        <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                          <th className="py-2 px-3 text-left">Section</th>
                          <th className="py-2 px-3 text-left">Sim Readiness</th>
                          <th className="py-2 px-3 text-right">Sim On-Hand</th>
                          <th className="py-2 px-3 text-right">7d Burn</th>
                          <th className="py-2 px-3 text-right">Stockout (d)</th>
                          <th className="py-2 px-3 text-right">Sim PO Qty</th>
                          <th className="py-2 px-3 text-left">Order By</th>
                        </tr>
                      </thead>
                      <tbody>
                        {(plan.supply_readiness ?? []).map((row) => (
                          <tr key={row.sku_category} className="border-b border-border last:border-b-0">
                            <td className="py-2 px-3 font-semibold text-ink">{humanizeCode(row.sku_category)}</td>
                            <td className="py-2 px-3">
                              <StatusText value={row.readiness_status} />
                            </td>
                            <td className="py-2 px-3 text-right font-mono tabular-nums">{row.on_hand_units}</td>
                            <td className="py-2 px-3 text-right font-mono tabular-nums">{row.projected_demand_7d}</td>
                            <td className="py-2 px-3 text-right font-mono tabular-nums">{row.days_until_stockout.toFixed(1)}</td>
                            <td className="py-2 px-3 text-right font-mono font-semibold tabular-nums">
                              {row.recommended_po_qty > 0 ? `+${row.recommended_po_qty}` : '0'}
                            </td>
                            <td className="py-2 px-3 font-mono text-xs">{row.order_by_date_ist}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>

                  <div>
                    <div className="flex flex-wrap items-center justify-between gap-2 mb-2">
                      <span className="text-xs font-semibold text-ink-muted">Sample 39-SKU Catalog Examples</span>
                      <select
                        aria-label="Inspect Synthetic Section SKUs"
                        value={activeSkuRec?.sku_category ?? ''}
                        onChange={(e) => setSelectedSkuCat(e.target.value)}
                        className="px-2.5 py-1 text-xs rounded-[6px] border border-border-strong bg-surface text-ink"
                      >
                        {recs.map((r) => (
                          <option key={r.sku_category} value={r.sku_category}>
                            {humanizeCode(r.sku_category)}
                          </option>
                        ))}
                      </select>
                    </div>
                    <div className="overflow-x-auto border border-border rounded-[6px]">
                      <table className="w-full border-collapse text-[12.5px] bg-surface">
                        <thead>
                          <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                            <th className="py-2 px-3 text-left">Subcategory</th>
                            <th className="py-2 px-3 text-left">Sample SKU</th>
                            <th className="py-2 px-3 text-right">Sim Margin</th>
                            <th className="py-2 px-3 text-right">Sim Qty</th>
                          </tr>
                        </thead>
                        <tbody>
                          {(activeSkuRec?.top_subgroups ?? []).map((s) => (
                            <tr key={s.sku_id} className="border-b border-border last:border-b-0">
                              <td className="py-2 px-3 font-semibold text-ink">{humanizeCode(s.sku_subgroup)}</td>
                              <td className="py-2 px-3 text-ink-secondary">{s.sku_name}</td>
                              <td className="py-2 px-3 text-right font-mono tabular-nums">{s.margin_pct.toFixed(1)}%</td>
                              <td className="py-2 px-3 text-right font-mono tabular-nums">{s.available_qty}</td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  </div>
                </div>
              )}

              {sandboxSubtab === 'crm' && ac && (
                <div className="grid grid-cols-1 lg:grid-cols-2 gap-5">
                  <div>
                    <h4 className="text-[13.5px] font-bold text-ink mb-2">Simulated CRM Cohorts</h4>
                    <div className="overflow-x-auto border border-border rounded-[6px]">
                      <table className="w-full border-collapse text-[12.5px] bg-surface">
                        <thead>
                          <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                            <th className="py-2 px-3 text-left">Cohort</th>
                            <th className="py-2 px-3 text-right">Users</th>
                            <th className="py-2 px-3 text-right">Sample AOV</th>
                            <th className="py-2 px-3 text-left">Channel</th>
                          </tr>
                        </thead>
                        <tbody>
                          {(ac.cohorts ?? []).map((c) => (
                            <tr key={c.cohort_name} className="border-b border-border last:border-b-0">
                              <td className="py-2 px-3 font-semibold text-ink">{c.cohort_name}</td>
                              <td className="py-2 px-3 text-right font-mono tabular-nums">{c.users.toLocaleString('en-IN')}</td>
                              <td className="py-2 px-3 text-right font-mono tabular-nums">{formatInr(c.avg_aov_inr)}</td>
                              <td className="py-2 px-3 text-ink-secondary">{c.recommended_channel}</td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  </div>

                  <div>
                    <h4 className="text-[13.5px] font-bold text-ink mb-2">Simulated Trending Queries (15m)</h4>
                    <div className="overflow-x-auto border border-border rounded-[6px]">
                      <table className="w-full border-collapse text-[12.5px] bg-surface">
                        <thead>
                          <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                            <th className="py-2 px-3 text-left">Query</th>
                            <th className="py-2 px-3 text-left">Section</th>
                            <th className="py-2 px-3 text-right">Lift</th>
                          </tr>
                        </thead>
                        <tbody>
                          {(sig.app_clickstream?.trending_queries ?? []).slice(0, 6).map((q) => (
                            <tr key={q.query} className="border-b border-border last:border-b-0">
                              <td className="py-2 px-3 font-semibold text-ink">{q.query}</td>
                              <td className="py-2 px-3 text-ink-secondary">{humanizeCode(q.sku_category)}</td>
                              <td className="py-2 px-3 text-right font-mono tabular-nums">{q.velocity_lift.toFixed(2)}x</td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  </div>
                </div>
              )}
            </div>
          )}
        </div>
      )}
    </section>
  );
};
