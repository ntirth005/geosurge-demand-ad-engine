import React, { useCallback, useEffect, useMemo, useState } from 'react';
import { apiClient, triggerDownload } from './lib/apiClient.ts';
import {
  buildCampaignBriefV2,
  buildMetroSummaryCsv,
  buildPinEconomicsCsv,
  computePortfolioRollup,
} from './lib/geosurgeLogic.ts';
import type {
  AdRule,
  AdRuleCreatePayload,
  CityFilter,
  DataSourceStatusRow,
  IncrementalityResponse,
  LaunchedCampaign,
  PendingBoostApproval,
  PinAssortmentResponse,
  PinHeatmapRow,
  SandboxCampaign,
  SevenPillarImpactResponse,
  SystemHealthResponse,
  WebhookAuditItem,
} from './lib/types.ts';
import { GeoHeatmapView } from './components/GeoHeatmapView.tsx';
import { IroasPipelineView } from './components/IroasPipelineView.tsx';
import { RulesApprovalsView } from './components/RulesApprovalsView.tsx';
import { StrategicBriefView } from './components/StrategicBriefView.tsx';
import { WebhooksSandboxView } from './components/WebhooksSandboxView.tsx';

type NavView = 'brief' | 'heatmap' | 'rules' | 'webhooks' | 'iroas';

const NAV_ITEMS: { id: NavView; label: string }[] = [
  { id: 'brief', label: 'Ad Brief' },
  { id: 'heatmap', label: 'Geo-Heatmap' },
  { id: 'rules', label: 'Rules & Approvals' },
  { id: 'webhooks', label: 'Webhooks & Sandbox' },
  { id: 'iroas', label: 'iROAS & Pipeline' },
];

export default function App() {
  const [activeView, setActiveView] = useState<NavView>('brief');
  const [cityFilter, setCityFilter] = useState<CityFilter>('ALL');
  const [selectedPinCode, setSelectedPinCode] = useState<string>('400050');

  const [errorMsg, setErrorMsg] = useState<string>('');
  const [simulating, setSimulating] = useState<boolean>(false);

  // Preview Strategic Planner + 7-Factor Assortment + 7-Pillar Live Signal state
  const [metroItems, setMetroItems] = useState<PinAssortmentResponse[]>([]);
  const [pinDetail, setPinDetail] = useState<PinAssortmentResponse | null>(null);
  const [dataSources, setDataSources] = useState<DataSourceStatusRow[]>([]);
  const [sevenPillar, setSevenPillar] = useState<SevenPillarImpactResponse | null>(null);
  const [sevenPillarLoading, setSevenPillarLoading] = useState<boolean>(false);
  const [refreshingSignals, setRefreshingSignals] = useState<boolean>(false);
  const [injectingPresetId, setInjectingPresetId] = useState<string | null>(null);

  // Streamlit Command Center Real-Data state
  const [health, setHealth] = useState<SystemHealthResponse | null>(null);
  const [heatmapPins, setHeatmapPins] = useState<PinHeatmapRow[]>([]);
  const [horizonOffsetH, setHorizonOffsetH] = useState<number>(0);
  const [rules, setRules] = useState<AdRule[]>([]);
  const [approvals, setApprovals] = useState<PendingBoostApproval[]>([]);
  const [webhookActionFilter, setWebhookActionFilter] = useState<string>('ALL');
  const [webhookStatusFilter, setWebhookStatusFilter] = useState<string>('ALL');
  const [webhookTotal, setWebhookTotal] = useState<number>(0);
  const [webhookLogs, setWebhookLogs] = useState<WebhookAuditItem[]>([]);
  const [sandboxCampaigns, setSandboxCampaigns] = useState<SandboxCampaign[]>([]);
  const [windowDays, setWindowDays] = useState<number>(7);
  const [incrementality, setIncrementality] = useState<IncrementalityResponse | null>(null);
  const [launchedCampaigns, setLaunchedCampaigns] = useState<LaunchedCampaign[]>([]);
  const [launching, setLaunching] = useState<boolean>(false);

  const loadPinDetail = useCallback(async (pinCode: string) => {
    setSevenPillarLoading(true);
    try {
      const [detail, impact] = await Promise.all([
        apiClient.getPinSignals(pinCode),
        apiClient.getSevenPillarImpact(pinCode).catch(() => null),
      ]);
      setPinDetail(detail);
      if (impact) {
        setSevenPillar(impact);
      }
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : 'Failed to load pin strategic brief.');
    } finally {
      setSevenPillarLoading(false);
    }
  }, []);

  const loadOperationalData = useCallback(
    async (
      city: CityFilter,
      offsetH: number,
      wDays: number,
      whAction: string,
      whStatus: string
    ) => {
      const [h, hm, r, appr, wh, camps, inc, launched] = await Promise.all([
        apiClient.getSystemHealth(),
        apiClient.getGeoHeatmap(city, offsetH),
        apiClient.getRules(city),
        apiClient.getApprovals(city, 'PENDING'),
        apiClient.getWebhookLogs({ cityId: city, action: whAction, deliveryStatus: whStatus, limit: 80 }),
        apiClient.getSandboxCampaigns(),
        apiClient.getIncrementality(city, wDays),
        apiClient.getLaunchedCampaigns(),
      ]);
      setHealth(h);
      setHeatmapPins(hm.pins ?? []);
      setRules(r.rules ?? []);
      setApprovals(appr.items ?? []);
      setWebhookTotal(wh.total ?? 0);
      setWebhookLogs(wh.items ?? []);
      setSandboxCampaigns(camps.campaigns ?? []);
      setIncrementality(inc);
      setLaunchedCampaigns(launched.items ?? []);
    },
    []
  );

  const loadCityBundle = useCallback(
    async (city: CityFilter, preferredPin?: string) => {
      setErrorMsg('');
      try {
        const [recData, srcs] = await Promise.all([
          apiClient.getAssortmentRecommendations(city),
          apiClient.getDataSources(),
          loadOperationalData(city, horizonOffsetH, windowDays, webhookActionFilter, webhookStatusFilter),
        ]);
        const items = recData.items ?? [];
        setMetroItems(items);
        setDataSources(srcs);

        const nextPin =
          preferredPin && items.some((i) => i.pin_code === preferredPin)
            ? preferredPin
            : items.some((i) => i.pin_code === selectedPinCode)
            ? selectedPinCode
            : items[0]?.pin_code || '400050';
        setSelectedPinCode(nextPin);
        await loadPinDetail(nextPin);
      } catch (err) {
        setErrorMsg(err instanceof Error ? err.message : 'Failed loading GeoSurge telemetry.');
      }
    },
    [horizonOffsetH, loadOperationalData, loadPinDetail, selectedPinCode, webhookActionFilter, webhookStatusFilter, windowDays]
  );

  // Initial load
  useEffect(() => {
    void loadCityBundle('ALL', '400050');
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // Re-fetch heatmap when horizon offset changes
  useEffect(() => {
    apiClient
      .getGeoHeatmap(cityFilter, horizonOffsetH)
      .then((hm) => setHeatmapPins(hm.pins ?? []))
      .catch(() => {});
  }, [cityFilter, horizonOffsetH]);

  // Re-fetch incrementality when analysis window changes
  useEffect(() => {
    apiClient
      .getIncrementality(cityFilter, windowDays)
      .then((inc) => setIncrementality(inc))
      .catch(() => {});
  }, [cityFilter, windowDays]);

  // Re-fetch webhooks when audit filters change
  useEffect(() => {
    apiClient
      .getWebhookLogs({
        cityId: cityFilter,
        action: webhookActionFilter,
        deliveryStatus: webhookStatusFilter,
        limit: 80,
      })
      .then((wh) => {
        setWebhookTotal(wh.total ?? 0);
        setWebhookLogs(wh.items ?? []);
      })
      .catch(() => {});
  }, [cityFilter, webhookActionFilter, webhookStatusFilter]);

  const handleCityChange = (nextCity: CityFilter) => {
    setCityFilter(nextCity);
    void loadCityBundle(nextCity);
  };

  const handlePinChange = (pinCode: string) => {
    setSelectedPinCode(pinCode);
    void loadPinDetail(pinCode);
  };

  const handleRefreshLiveSignals = async () => {
    setRefreshingSignals(true);
    setErrorMsg('');
    try {
      const res = await apiClient.refreshLiveSignals(selectedPinCode);
      if (res.seven_pillar) {
        setSevenPillar(res.seven_pillar);
      } else {
        const fresh = await apiClient.getSevenPillarImpact(selectedPinCode);
        setSevenPillar(fresh);
      }
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : 'Failed to refresh live web signals.');
    } finally {
      setRefreshingSignals(false);
    }
  };

  const handleInjectSignalPreset = async (presetId: string) => {
    setInjectingPresetId(presetId);
    setErrorMsg('');
    try {
      const res = await apiClient.simulateSignal({ pin_code: selectedPinCode, preset_id: presetId });
      setSevenPillar(res.seven_pillar);
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : 'Signal injection failed.');
    } finally {
      setInjectingPresetId(null);
    }
  };

  const handleResetSignalPresets = async () => {
    setInjectingPresetId('__reset__');
    setErrorMsg('');
    try {
      const res = await apiClient.simulateSignal({ pin_code: selectedPinCode, reset: true });
      setSevenPillar(res.seven_pillar);
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : 'Failed to reset live signals.');
    } finally {
      setInjectingPresetId(null);
    }
  };

  const handleSimulate = async (payload: {
    pin_code: string;
    reset?: boolean;
    precip_mm?: number;
    apparent_temp_c?: number;
    us_aqi?: number;
    force_oos_category?: string;
  }) => {
    setSimulating(true);
    setErrorMsg('');
    try {
      await apiClient.simulatePin(payload);
      await loadCityBundle(cityFilter, payload.pin_code);
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : 'Simulation failed.');
    } finally {
      setSimulating(false);
    }
  };

  const handleExportBrief = () => {
    if (!pinDetail) return;
    const payload = buildCampaignBriefV2(pinDetail);
    triggerDownload(
      `geosurge_campaign_brief_${pinDetail.pin_code}.json`,
      JSON.stringify(payload, null, 2),
      'application/json'
    );
  };

  const handleExportPinCsv = () => {
    if (!pinDetail) return;
    triggerDownload(
      `geosurge_pin_economics_${pinDetail.pin_code}.csv`,
      buildPinEconomicsCsv(pinDetail),
      'text/csv;charset=utf-8'
    );
  };

  const handleExportMetroCsv = () => {
    if (!metroItems.length) return;
    triggerDownload(
      `geosurge_metro_strategy_${cityFilter.toLowerCase()}.csv`,
      buildMetroSummaryCsv(metroItems),
      'text/csv;charset=utf-8'
    );
  };

  const refreshOps = () =>
    loadOperationalData(cityFilter, horizonOffsetH, windowDays, webhookActionFilter, webhookStatusFilter);

  const handleLaunchOrPause = async (action: 'LAUNCH' | 'PAUSE', variant: 'A' | 'B') => {
    if (!pinDetail?.strategic_plan?.ad_brief) return;
    const brief = pinDetail.strategic_plan.ad_brief;
    const headline =
      variant === 'B' && brief.variant_b_headline ? brief.variant_b_headline : brief.headline;
    setLaunching(true);
    setErrorMsg('');
    try {
      await apiClient.launchCampaign({
        pin_code: pinDetail.pin_code,
        campaign_name: brief.campaign_name,
        primary_category: brief.primary_category,
        offer_title: brief.bundle_offer?.title || brief.primary_category,
        creative_variant: variant,
        headline,
        daily_budget_inr: brief.daily_budget_inr,
        expected_net_profit_inr: brief.expected_net_profit_inr,
        channels: (brief.channel_mix ?? []).map((c) => c.channel),
        reach_users: brief.eligible_push_reach,
        action,
      });
      await refreshOps();
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : 'Campaign dispatch failed.');
    } finally {
      setLaunching(false);
    }
  };

  const livePinSet = useMemo(
    () => new Set(launchedCampaigns.filter((c) => c.status === 'LIVE').map((c) => c.pin_code)),
    [launchedCampaigns]
  );

  const portfolioRollup = useMemo(
    () => computePortfolioRollup(metroItems, heatmapPins, approvals.length, livePinSet),
    [metroItems, heatmapPins, approvals.length, livePinSet]
  );

  const currentPinOpsRow = useMemo(
    () => heatmapPins.find((p) => p.pin_code === selectedPinCode) ?? null,
    [heatmapPins, selectedPinCode]
  );

  const currentLaunchedCampaign = useMemo(
    () => launchedCampaigns.find((c) => c.pin_code === selectedPinCode) ?? null,
    [launchedCampaigns, selectedPinCode]
  );

  const weatherSig = pinDetail?.signals?.weather_aqi;

  return (
    <div className="min-h-screen bg-canvas text-ink">
      {/* Strict 3-Zone Top Bar Contract (Preview Server Architecture) */}
      <header className="bg-surface border-b border-border sticky top-0 z-30">
        <div className="max-w-[1360px] mx-auto px-4 sm:px-7 py-3.5 flex items-center justify-between gap-6 lg:gap-8">
          {/* Zone 1: Single-element brand wordmark */}
          <a
            href="#top"
            onClick={(e) => {
              e.preventDefault();
              setActiveView('brief');
            }}
            className="font-display text-[18px] font-bold tracking-[-0.025em] text-ink no-underline whitespace-nowrap shrink-0"
          >
            GeoSurge
          </a>

          {/* Zone 2: 5 concise single-line navigation links */}
          <nav className="hidden md:flex items-center gap-6" aria-label="Primary Navigation">
            {NAV_ITEMS.map((item) => (
              <button
                key={item.id}
                type="button"
                onClick={() => setActiveView(item.id)}
                aria-current={activeView === item.id ? 'page' : undefined}
                className={`text-[13.5px] font-medium pb-0.5 border-b-2 whitespace-nowrap shrink-0 transition-colors cursor-pointer bg-transparent ${
                  activeView === item.id
                    ? 'text-ink border-accent font-semibold'
                    : 'text-ink-secondary border-transparent hover:text-ink hover:border-border-strong'
                }`}
              >
                {item.label}
              </button>
            ))}
          </nav>

          {/* Zone 3: 1 primary CTA action */}
          <button
            type="button"
            onClick={handleExportBrief}
            className="px-4 py-2 text-[13px] font-semibold text-white bg-accent hover:bg-accent-hover rounded-[6px] whitespace-nowrap shrink-0 transition-colors cursor-pointer"
          >
            Export Campaign Brief
          </button>
        </div>

        {/* Mobile compact nav row (only < md) */}
        <nav
          className="flex md:hidden items-center gap-1 overflow-x-auto px-4 pb-2.5 border-t border-border/60 pt-2"
          aria-label="Mobile Navigation"
        >
          {NAV_ITEMS.map((item) => (
            <button
              key={item.id}
              type="button"
              onClick={() => setActiveView(item.id)}
              className={`px-2.5 py-1 text-xs font-semibold rounded-[6px] whitespace-nowrap shrink-0 cursor-pointer ${
                activeView === item.id ? 'bg-accent-tint text-accent' : 'text-ink-secondary'
              }`}
            >
              {item.label}
            </button>
          ))}
        </nav>
      </header>

      <main id="top" className="max-w-[1360px] mx-auto px-4 sm:px-7 pt-6 pb-16 flex flex-col gap-7">
        {errorMsg && (
          <div role="alert" className="px-4 py-3 rounded-[6px] border border-[#fecaca] bg-danger-tint text-danger text-[13.5px]">
            {errorMsg}
          </div>
        )}

        {/* Context Selector Bar (Identical to Preview Server) */}
        <section
          aria-label="Location and Export Controls"
          className="flex flex-wrap items-center justify-between gap-4 pb-4 border-b border-border"
        >
          <div className="flex flex-wrap items-center gap-2.5">
            <select
              aria-label="Metro Filter"
              value={cityFilter}
              onChange={(e) => handleCityChange(e.target.value as CityFilter)}
              className="px-3.5 py-2 text-[13px] rounded-[6px] border border-border-strong bg-surface text-ink cursor-pointer"
            >
              <option value="ALL">All Metros (30 Pins)</option>
              <option value="BOM">Mumbai (BOM)</option>
              <option value="BLR">Bengaluru (BLR)</option>
              <option value="DEL">Delhi NCR (DEL)</option>
            </select>

            <select
              aria-label="Pin Code Selector"
              value={selectedPinCode}
              onChange={(e) => handlePinChange(e.target.value)}
              className="px-3.5 py-2 text-[13px] rounded-[6px] border border-border-strong bg-surface text-ink cursor-pointer min-w-[230px]"
            >
              {metroItems.map((it) => (
                <option key={it.pin_code} value={it.pin_code}>
                  {it.pin_code} · {it.zone_name} ({it.city_id})
                </option>
              ))}
            </select>
          </div>

          <div className="flex flex-wrap items-center gap-x-2 gap-y-1 text-[13px] text-ink-muted">
            {pinDetail ? (
              <>
                <strong className="text-ink-secondary font-semibold">
                  {pinDetail.zone_name} ({pinDetail.pin_code})
                </strong>
                <span aria-hidden="true">·</span>
                <span>{pinDetail.city_id}</span>
                <span aria-hidden="true">·</span>
                {pinDetail.cohort === 'CONTROL' ? (
                  <strong className="text-danger font-semibold">Control Holdout</strong>
                ) : (
                  <span>Treatment Cohort</span>
                )}
                <span className="hidden sm:inline" aria-hidden="true">·</span>
                <span className="font-mono text-xs tabular-nums">
                  {weatherSig?.precip_mm ?? 0} mm rain, {weatherSig?.apparent_temp_c ?? 28}°C, AQI{' '}
                  {weatherSig?.us_aqi ?? 75}
                </span>
              </>
            ) : (
              <span>Loading hyper-local context…</span>
            )}
          </div>

          <div className="flex items-center gap-2">
            <button
              type="button"
              onClick={handleExportPinCsv}
              className="px-3.5 py-2 text-[13px] font-medium text-ink-secondary bg-surface border border-border-strong hover:bg-surface-subtle hover:text-ink rounded-[6px] whitespace-nowrap shrink-0 cursor-pointer"
            >
              Export Pin CSV
            </button>
            <button
              type="button"
              onClick={handleExportMetroCsv}
              className="px-3.5 py-2 text-[13px] font-medium text-ink-secondary bg-surface border border-border-strong hover:bg-surface-subtle hover:text-ink rounded-[6px] whitespace-nowrap shrink-0 cursor-pointer"
            >
              Export Metro CSV
            </button>
          </div>
        </section>

        {/* Active Workspace View */}
        {activeView === 'brief' && (
          <StrategicBriefView
            detail={pinDetail}
            sources={dataSources}
            rollup={portfolioRollup}
            pinOpsRow={currentPinOpsRow}
            launchedCampaign={currentLaunchedCampaign}
            launching={launching}
            simulating={simulating}
            sevenPillar={sevenPillar}
            sevenPillarLoading={sevenPillarLoading}
            refreshingSignals={refreshingSignals}
            injectingPresetId={injectingPresetId}
            onSelectPin={handlePinChange}
            onOpenApprovals={() => setActiveView('rules')}
            onLaunchOrPause={handleLaunchOrPause}
            onRefreshLiveSignals={handleRefreshLiveSignals}
            onInjectSignalPreset={handleInjectSignalPreset}
            onResetSignalPresets={handleResetSignalPresets}
            onSimulate={handleSimulate}
          />
        )}

        {activeView === 'heatmap' && (
          <GeoHeatmapView
            cityFilter={cityFilter}
            pins={heatmapPins}
            selectedPinCode={selectedPinCode}
            horizonOffsetH={horizonOffsetH}
            onSelectPin={handlePinChange}
            onChangeHorizonOffset={setHorizonOffsetH}
          />
        )}

        {activeView === 'rules' && (
          <RulesApprovalsView
            rules={rules}
            approvals={approvals}
            onEvaluateRules={async () => {
              const res = await apiClient.evaluateRules();
              await refreshOps();
              return res;
            }}
            onCreateRule={async (payload: AdRuleCreatePayload) => {
              await apiClient.createRule(payload);
              await refreshOps();
            }}
            onToggleRule={async (rule: AdRule) => {
              await apiClient.updateRule(rule.rule_id, { is_enabled: !rule.is_enabled });
              await refreshOps();
            }}
            onDeleteRule={async (ruleId: string) => {
              await apiClient.deleteRule(ruleId);
              await refreshOps();
            }}
            onDecideApproval={async (approvalId: string, decision: 'APPROVE' | 'REJECT') => {
              await apiClient.decideApproval(approvalId, decision);
              await refreshOps();
            }}
          />
        )}

        {activeView === 'webhooks' && (
          <WebhooksSandboxView
            totalLogs={webhookTotal}
            logs={webhookLogs}
            campaigns={sandboxCampaigns}
            actionFilter={webhookActionFilter}
            statusFilter={webhookStatusFilter}
            onChangeActionFilter={setWebhookActionFilter}
            onChangeStatusFilter={setWebhookStatusFilter}
            onReplayWebhook={async (logId: string) => {
              await apiClient.replayWebhook(logId);
              await refreshOps();
            }}
          />
        )}

        {activeView === 'iroas' && (
          <IroasPipelineView
            incrementality={incrementality}
            windowDays={windowDays}
            onChangeWindowDays={setWindowDays}
            health={health}
            pins={heatmapPins}
            rules={rules}
            logs={webhookLogs}
            campaigns={sandboxCampaigns}
          />
        )}
      </main>
    </div>
  );
}
