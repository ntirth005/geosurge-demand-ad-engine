import React, { useMemo } from 'react';
import {
  Bar,
  BarChart,
  CartesianGrid,
  Cell,
  ReferenceLine,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import {
  buildPinUnderTheHoodSteps,
  formatShapFeatureLabel,
  humanizeCode,
  toIstTimestamp,
} from '../lib/geosurgeLogic.ts';
import type { CityFilter, PinHeatmapRow } from '../lib/types.ts';
import { StatusText } from './StatusText.tsx';

interface GeoHeatmapViewProps {
  cityFilter: CityFilter;
  pins: PinHeatmapRow[];
  selectedPinCode: string;
  horizonOffsetH: number;
  onSelectPin: (pinCode: string) => void;
  onChangeHorizonOffset: (offset: number) => void;
}

const SINGLE_CITY_BOUNDS: Record<'BOM' | 'BLR' | 'DEL', { minLat: number; maxLat: number; minLon: number; maxLon: number; title: string }> = {
  BOM: { minLat: 18.90, maxLat: 19.22, minLon: 72.79, maxLon: 72.94, title: 'Mumbai (BOM)' },
  BLR: { minLat: 12.86, maxLat: 13.06, minLon: 77.54, maxLon: 77.79, title: 'Bengaluru (BLR)' },
  DEL: { minLat: 28.43, maxLat: 28.67, minLon: 77.01, maxLon: 77.40, title: 'Delhi NCR (DEL)' },
};

function spikeFill(score: number): string {
  if (score >= 75) return '#dc2626';
  if (score >= 50) return '#d97706';
  return '#15803d';
}

function ringStroke(pin: PinHeatmapRow): string {
  if (pin.is_store_unserviceable || pin.live_capacity_utilization_pct >= 85) return '#b91c1c';
  if (pin.cohort === 'TREATMENT') return '#0f4c81';
  return '#64748b';
}

interface ProjectedPin {
  pin: PinHeatmapRow;
  cx: number;
  cy: number;
  r: number;
}

function projectCityPins(
  cityPins: PinHeatmapRow[],
  cityId: 'BOM' | 'BLR' | 'DEL',
  width: number,
  height: number,
  padX: number,
  padY: number,
  minRadius: number,
  maxRadiusAdd: number
): ProjectedPin[] {
  const b = SINGLE_CITY_BOUNDS[cityId];
  const pts = cityPins.map((pin) => {
    const nx = (pin.lon - b.minLon) / Math.max(0.01, b.maxLon - b.minLon);
    const ny = 1 - (pin.lat - b.minLat) / Math.max(0.01, b.maxLat - b.minLat);
    return {
      pin,
      cx: padX + Math.min(1, Math.max(0, nx)) * (width - padX * 2),
      cy: padY + Math.min(1, Math.max(0, ny)) * (height - padY * 2),
      r: minRadius + (pin.spike_score / 100) * maxRadiusAdd,
    };
  });

  // Gentle iterative collision separation so adjacent pins in dense zones remain individually clickable
  for (let iter = 0; iter < 12; iter += 1) {
    for (let i = 0; i < pts.length; i += 1) {
      for (let j = i + 1; j < pts.length; j += 1) {
        const dx = pts[j].cx - pts[i].cx;
        const dy = pts[j].cy - pts[i].cy;
        const dist = Math.hypot(dx, dy) || 0.01;
        const minDist = pts[i].r + pts[j].r + 5;
        if (dist < minDist) {
          const push = (minDist - dist) / 2;
          const ux = dx / dist;
          const uy = dy / dist;
          pts[i].cx = Math.min(width - padX * 0.6, Math.max(padX * 0.6, pts[i].cx - ux * push));
          pts[i].cy = Math.min(height - padY * 0.6, Math.max(padY * 0.6, pts[i].cy - uy * push));
          pts[j].cx = Math.min(width - padX * 0.6, Math.max(padX * 0.6, pts[j].cx + ux * push));
          pts[j].cy = Math.min(height - padY * 0.6, Math.max(padY * 0.6, pts[j].cy + uy * push));
        }
      }
    }
  }
  return pts;
}

export const GeoHeatmapView: React.FC<GeoHeatmapViewProps> = ({
  cityFilter,
  pins,
  selectedPinCode,
  horizonOffsetH,
  onSelectPin,
  onChangeHorizonOffset,
}) => {
  const selected = useMemo(
    () => pins.find((p) => p.pin_code === selectedPinCode) ?? pins[0] ?? null,
    [pins, selectedPinCode]
  );

  const activeBoosts = pins.filter((p) => p.current_state === 'BOOST_ACTIVE').length;
  const maxScore = pins.reduce((m, p) => Math.max(m, p.spike_score), 0);
  const totalHot15m = pins.reduce((s, p) => s + p.hot_orders_15m, 0);
  const supplyAlerts = pins.filter(
    (p) => p.live_capacity_utilization_pct >= 85 || p.is_store_unserviceable
  ).length;

  const facetMetros: ('BOM' | 'BLR' | 'DEL')[] =
    cityFilter === 'ALL' ? ['BOM', 'BLR', 'DEL'] : [cityFilter];

  const singleProjected = useMemo(() => {
    if (cityFilter === 'ALL') return [];
    return projectCityPins(pins, cityFilter, 620, 360, 62, 46, 8, 10);
  }, [pins, cityFilter]);

  const facetProjected = useMemo(() => {
    if (cityFilter !== 'ALL') return null;
    return {
      BOM: projectCityPins(
        pins.filter((p) => p.city_id === 'BOM'),
        'BOM',
        220,
        320,
        28,
        34,
        6,
        7
      ),
      BLR: projectCityPins(
        pins.filter((p) => p.city_id === 'BLR'),
        'BLR',
        220,
        320,
        28,
        34,
        6,
        7
      ),
      DEL: projectCityPins(
        pins.filter((p) => p.city_id === 'DEL'),
        'DEL',
        220,
        320,
        28,
        34,
        6,
        7
      ),
    };
  }, [pins, cityFilter]);

  const mapHeading =
    cityFilter === 'ALL'
      ? 'India Metro Network — 30 Pin Zones (Geo-Scaled Facets)'
      : `${SINGLE_CITY_BOUNDS[cityFilter].title} — 10 Dark-Store Pin Zones`;

  const trace = selected ? buildPinUnderTheHoodSteps(selected) : null;
  const shapChartData = (selected?.top_drivers ?? []).map((d) => ({
    feature: formatShapFeatureLabel(d.feature),
    impact: d.shap_impact,
    value: d.value ?? '—',
  }));

  return (
    <div className="flex flex-col gap-7">
      <section className="bg-surface border border-border rounded-[10px] p-6 sm:px-7 sm:py-6">
        <div className="flex flex-wrap items-baseline justify-between gap-4 pb-5 border-b border-border">
          <div>
            <h1 className="text-[22px] font-bold tracking-[-0.02em] text-ink m-0">
              Live Demand Geo-Heatmap &amp; SHAP Explainability
            </h1>
            <p className="text-[13.5px] text-ink-muted mt-1 mb-0">
              Counterfactual spike scoring across 30 Indian metro pin codes with dark-store capacity circuit breakers.
            </p>
          </div>
          <label className="flex items-center gap-3 text-[13px] font-medium text-ink-secondary">
            <span>Forecast Horizon Offset</span>
            <input
              type="range"
              min={0}
              max={23}
              step={1}
              value={horizonOffsetH}
              onChange={(e) => onChangeHorizonOffset(Number(e.target.value))}
              aria-label="Forecast Horizon Offset Hours"
              className="w-32"
            />
            <span className="font-mono text-xs font-semibold text-accent min-w-[44px] tabular-nums">
              +{horizonOffsetH}h UTC
            </span>
          </label>
        </div>

        {/* 4-Column KPI Strip */}
        <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-5 py-5 border-b border-border">
          <div className="flex flex-col gap-0.5">
            <span className="text-[12.5px] font-medium text-ink-muted">Active Boosts</span>
            <span className="font-mono text-[22px] font-semibold text-ink tabular-nums">{activeBoosts}</span>
            <span className="text-[12.5px] text-ink-muted">Treatment pins currently in BOOST_ACTIVE</span>
          </div>
          <div className="flex flex-col gap-0.5">
            <span className="text-[12.5px] font-medium text-ink-muted">Peak Spike Score</span>
            <span className="font-mono text-[22px] font-semibold text-ink tabular-nums">
              {maxScore.toFixed(1)} / 100
            </span>
            <span className="text-[12.5px] text-ink-muted">Highest exogenous demand lift in filter</span>
          </div>
          <div className="flex flex-col gap-0.5">
            <span className="text-[12.5px] font-medium text-ink-muted">Live 15m Orders</span>
            <span className="font-mono text-[22px] font-semibold text-ink tabular-nums">
              {totalHot15m.toLocaleString('en-IN')}
            </span>
            <span className="text-[12.5px] text-ink-muted">Hot tumbling-window order velocity</span>
          </div>
          <div className="flex flex-col gap-0.5">
            <span className="text-[12.5px] font-medium text-ink-muted">Supply Alerts (&gt;=85%)</span>
            <span className="font-mono text-[22px] font-semibold text-ink tabular-nums">{supplyAlerts}</span>
            <span className="text-[12.5px] text-ink-muted">Dark stores guarded by circuit breaker</span>
          </div>
        </div>

        {/* 2-Column Map + Pin SHAP & Trace Inspector */}
        <div className="grid grid-cols-1 lg:grid-cols-[1.25fr_1fr] gap-8 pt-5">
          <div>
            <div className="flex items-center justify-between mb-2">
              <h2 className="text-[14.5px] font-bold text-ink m-0">{mapHeading}</h2>
              <span className="font-mono text-xs text-ink-muted">Click any pin marker to inspect</span>
            </div>

            {cityFilter === 'ALL' && facetProjected ? (
              <div className="grid grid-cols-1 sm:grid-cols-3 gap-2.5">
                {facetMetros.map((cid) => {
                  const pts = facetProjected[cid];
                  const activeCount = pts.filter((p) => p.pin.current_state === 'BOOST_ACTIVE').length;
                  return (
                    <div key={cid} className="border border-border rounded-[6px] bg-[#f4f6fa] overflow-hidden">
                      <div className="flex items-center justify-between px-3 py-1.5 bg-surface-subtle border-b border-border text-[11.5px]">
                        <span className="font-semibold text-ink">{SINGLE_CITY_BOUNDS[cid].title}</span>
                        <span className="font-mono text-[11px] text-ink-muted tabular-nums">
                          {activeCount} active
                        </span>
                      </div>
                      <svg
                        viewBox="0 0 220 320"
                        className="w-full h-[310px] block"
                        role="img"
                        aria-label={`${SINGLE_CITY_BOUNDS[cid].title} 10-pin map`}
                      >
                        {[80, 160, 240].map((y) => (
                          <line key={`h-${y}`} x1={0} y1={y} x2={220} y2={y} stroke="#e3e7ee" strokeDasharray="3 4" />
                        ))}
                        {[73, 146].map((x) => (
                          <line key={`v-${x}`} x1={x} y1={0} x2={x} y2={320} stroke="#e3e7ee" strokeDasharray="3 4" />
                        ))}
                        {pts.map(({ pin, cx, cy, r }) => {
                          const isSelected = selected?.pin_code === pin.pin_code;
                          return (
                            <g
                              key={pin.pin_code}
                              onClick={() => onSelectPin(pin.pin_code)}
                              className="cursor-pointer"
                              role="button"
                              tabIndex={0}
                              aria-label={`${pin.zone_name} ${pin.pin_code} score ${pin.spike_score}`}
                              onKeyDown={(e) => {
                                if (e.key === 'Enter' || e.key === ' ') onSelectPin(pin.pin_code);
                              }}
                            >
                              {isSelected && (
                                <circle
                                  cx={cx}
                                  cy={cy}
                                  r={r + 5}
                                  fill="none"
                                  stroke="#0f4c81"
                                  strokeWidth={2}
                                  strokeDasharray="3 2"
                                />
                              )}
                              <circle
                                cx={cx}
                                cy={cy}
                                r={r}
                                fill={spikeFill(pin.spike_score)}
                                fillOpacity={0.84}
                                stroke={ringStroke(pin)}
                                strokeWidth={isSelected ? 2.5 : 1.75}
                              />
                              <title>{`${pin.zone_name} (${pin.pin_code}) · Score ${pin.spike_score.toFixed(1)} · ${pin.cohort}`}</title>
                              {isSelected && (
                                <text
                                  x={Math.min(182, Math.max(38, cx))}
                                  y={cy > 48 ? cy - r - 6 : cy + r + 13}
                                  textAnchor="middle"
                                  fontSize="9.5"
                                  fontFamily="JetBrains Mono, monospace"
                                  fontWeight={700}
                                  fill="#0f172a"
                                >
                                  {pin.zone_name}
                                </text>
                              )}
                            </g>
                          );
                        })}
                      </svg>
                    </div>
                  );
                })}
              </div>
            ) : (
              <div className="border border-border rounded-[6px] bg-[#f4f6fa] overflow-hidden">
                <svg
                  viewBox="0 0 620 360"
                  className="w-full h-[350px] block"
                  role="img"
                  aria-label="Interactive Metro Geo-Heatmap"
                >
                  {[72, 144, 216, 288].map((y) => (
                    <line key={`h-${y}`} x1={0} y1={y} x2={620} y2={y} stroke="#e3e7ee" strokeDasharray="3 4" />
                  ))}
                  {[124, 248, 372, 496].map((x) => (
                    <line key={`v-${x}`} x1={x} y1={0} x2={x} y2={360} stroke="#e3e7ee" strokeDasharray="3 4" />
                  ))}
                  {singleProjected.map(({ pin, cx, cy, r }) => {
                    const isSelected = selected?.pin_code === pin.pin_code;
                    return (
                      <g
                        key={pin.pin_code}
                        onClick={() => onSelectPin(pin.pin_code)}
                        className="cursor-pointer"
                        role="button"
                        tabIndex={0}
                        aria-label={`${pin.zone_name} ${pin.pin_code} score ${pin.spike_score}`}
                        onKeyDown={(e) => {
                          if (e.key === 'Enter' || e.key === ' ') onSelectPin(pin.pin_code);
                        }}
                      >
                        {isSelected && (
                          <circle cx={cx} cy={cy} r={r + 6} fill="none" stroke="#0f4c81" strokeWidth={2} strokeDasharray="3 2" />
                        )}
                        <circle
                          cx={cx}
                          cy={cy}
                          r={r}
                          fill={spikeFill(pin.spike_score)}
                          fillOpacity={0.84}
                          stroke={ringStroke(pin)}
                          strokeWidth={isSelected ? 3 : 2}
                        />
                        <text
                          x={cx}
                          y={cy > 44 ? cy - r - 6 : cy + r + 14}
                          textAnchor="middle"
                          fontSize="10.5"
                          fontFamily="JetBrains Mono, monospace"
                          fontWeight={isSelected ? 700 : 500}
                          fill="#0f172a"
                        >
                          {pin.zone_name} ({pin.spike_score.toFixed(0)})
                        </text>
                      </g>
                    );
                  })}
                </svg>
              </div>
            )}

            <div className="flex flex-wrap gap-4 mt-2.5 text-xs text-ink-muted">
              <span>Fill: Green &lt;50 · Amber 50–74 · Crimson &gt;=75 Surge</span>
              <span aria-hidden="true">·</span>
              <span>Border: Cobalt Treatment · Slate Control Lock · Red Overloaded (&gt;=85%)</span>
            </div>
          </div>

          {/* Right column: Selected Pin SHAP + Under the Hood Trace */}
          {selected && trace && (
            <div className="flex flex-col gap-4">
              <div className="bg-surface-subtle rounded-[6px] p-4">
                <div className="flex flex-wrap items-center justify-between gap-2 mb-1.5">
                  <h2 className="text-[15px] font-bold text-ink m-0">
                    {selected.zone_name} ({selected.pin_code})
                  </h2>
                  <StatusText value={selected.current_state} />
                </div>
                <div className="flex flex-wrap gap-x-3 gap-y-1 text-xs text-ink-secondary font-mono tabular-nums">
                  <span>Cohort: {selected.cohort}</span>
                  <span>·</span>
                  <span>Mode: {selected.scoring_mode}</span>
                  <span>·</span>
                  <span>Active: {selected.active_multiplier.toFixed(2)}x</span>
                  <span>·</span>
                  <span>Theme: {selected.active_sku_theme || 'Default'}</span>
                </div>
                <div className="flex flex-wrap gap-x-3 gap-y-1 text-xs text-ink-secondary font-mono tabular-nums mt-1">
                  <span>
                    Pred/Base: {selected.predicted_orders.toFixed(1)} vs {selected.counterfactual_baseline_orders.toFixed(1)} (
                    +{selected.exogenous_lift_pct.toFixed(1)}%)
                  </span>
                  <span>·</span>
                  <span>Util: {selected.live_capacity_utilization_pct.toFixed(1)}%</span>
                  <span>·</span>
                  <span>ETA: {selected.live_rider_eta_min}m</span>
                </div>
              </div>

              <div>
                <h3 className="text-[13.5px] font-bold text-ink mb-2">
                  SHAP Feature Attribution — Extra Orders/hr ({selected.primary_driver_category})
                </h3>
                <div className="h-[200px] border border-border rounded-[6px] p-2 bg-surface">
                  <ResponsiveContainer width="100%" height="100%">
                    <BarChart data={shapChartData} layout="vertical" margin={{ top: 4, right: 18, left: 10, bottom: 4 }}>
                      <CartesianGrid strokeDasharray="3 3" stroke="#e3e7ee" horizontal={false} />
                      <XAxis type="number" tick={{ fontSize: 11, fill: '#64748b' }} />
                      <YAxis
                        type="category"
                        dataKey="feature"
                        width={145}
                        tick={{ fontSize: 11, fill: '#334155' }}
                      />
                      <ReferenceLine x={0} stroke="#94a3b8" />
                      <Tooltip
                        formatter={(val: unknown) => [`${Number(val) >= 0 ? '+' : ''}${Number(val).toFixed(1)} orders/hr`, 'SHAP Impact']}
                        contentStyle={{ fontSize: 12, borderRadius: 6, borderColor: '#e3e7ee' }}
                      />
                      <Bar dataKey="impact" radius={[0, 3, 3, 0]}>
                        {shapChartData.map((entry, idx) => (
                          <Cell key={idx} fill={entry.impact >= 0 ? '#0f4c81' : '#dc2626'} />
                        ))}
                      </Bar>
                    </BarChart>
                  </ResponsiveContainer>
                </div>
              </div>

              <div className="text-[12.5px] text-ink-secondary space-y-1.5 border-t border-border pt-3">
                <div className="font-mono text-[11.5px] text-ink-muted">
                  Under the Hood · {toIstTimestamp(selected.forecast_hour_utc)}
                </div>
                <p className="m-0">
                  <strong className="text-ink">1. Signals:</strong> {trace.signalsSummary}
                </p>
                <p className="m-0">
                  <strong className="text-ink">2. Counterfactual AI:</strong> {trace.mlSummary}
                </p>
                <p className="m-0">
                  <strong className="text-ink">3. Decision:</strong> {trace.decisionSummary}
                </p>
              </div>
            </div>
          )}
        </div>
      </section>

      {/* Full 30-Pin Enterprise Table */}
      <section className="bg-surface border border-border rounded-[10px] p-6 sm:px-7 sm:py-6">
        <div className="mb-4">
          <h2 className="text-[17px] font-bold tracking-[-0.015em] text-ink m-0">
            All {pins.length} Metro Pin Codes — Live Scores, State &amp; Supply Capacity
          </h2>
          <p className="text-[13px] text-ink-muted mt-1 mb-0">
            Click any row to inspect SHAP drivers and guardrail reasoning above.
          </p>
        </div>
        <div className="overflow-x-auto border border-border rounded-[6px]">
          <table className="w-full border-collapse text-[13px] bg-surface">
            <thead>
              <tr className="bg-surface-subtle border-b border-border text-xs font-semibold text-ink-secondary">
                <th className="py-2.5 px-3 text-left">City</th>
                <th className="py-2.5 px-3 text-left">Pin</th>
                <th className="py-2.5 px-3 text-left">Zone</th>
                <th className="py-2.5 px-3 text-left">Cohort</th>
                <th className="py-2.5 px-3 text-right">Spike Score</th>
                <th className="py-2.5 px-3 text-right">Rec. Mult</th>
                <th className="py-2.5 px-3 text-left">Driver</th>
                <th className="py-2.5 px-3 text-left">State</th>
                <th className="py-2.5 px-3 text-right">Active Mult</th>
                <th className="py-2.5 px-3 text-right">Hot 15m</th>
                <th className="py-2.5 px-3 text-right">Store Util</th>
                <th className="py-2.5 px-3 text-right">Rider ETA</th>
              </tr>
            </thead>
            <tbody>
              {pins.map((row) => {
                const isSel = selected?.pin_code === row.pin_code;
                return (
                  <tr
                    key={row.pin_code}
                    onClick={() => onSelectPin(row.pin_code)}
                    className={`border-b border-border last:border-b-0 cursor-pointer transition-colors ${
                      isSel ? 'bg-accent-tint/60' : 'hover:bg-[#fafbfd]'
                    }`}
                  >
                    <td className="py-2.5 px-3 font-mono text-xs">{row.city_id}</td>
                    <td className="py-2.5 px-3 font-mono text-xs font-semibold text-ink">{row.pin_code}</td>
                    <td className="py-2.5 px-3 font-medium text-ink">{row.zone_name}</td>
                    <td className="py-2.5 px-3">
                      <StatusText value={row.cohort} />
                    </td>
                    <td className="py-2.5 px-3 text-right font-mono text-[12.5px] font-semibold tabular-nums">
                      {row.spike_score.toFixed(1)}
                    </td>
                    <td className="py-2.5 px-3 text-right font-mono text-[12.5px] tabular-nums">
                      {row.recommended_multiplier.toFixed(2)}x
                    </td>
                    <td className="py-2.5 px-3 text-ink-secondary">{humanizeCode(row.primary_driver_category)}</td>
                    <td className="py-2.5 px-3">
                      <StatusText value={row.current_state} />
                    </td>
                    <td className="py-2.5 px-3 text-right font-mono text-[12.5px] tabular-nums">
                      {row.active_multiplier.toFixed(2)}x
                    </td>
                    <td className="py-2.5 px-3 text-right font-mono text-[12.5px] tabular-nums">{row.hot_orders_15m}</td>
                    <td
                      className={`py-2.5 px-3 text-right font-mono text-[12.5px] tabular-nums ${
                        row.live_capacity_utilization_pct >= 85 ? 'text-danger font-semibold' : ''
                      }`}
                    >
                      {row.live_capacity_utilization_pct.toFixed(1)}%
                    </td>
                    <td className="py-2.5 px-3 text-right font-mono text-[12.5px] tabular-nums">
                      {row.live_rider_eta_min}m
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
