import type {
  AdRule,
  AdRuleCreatePayload,
  CityFilter,
  DataSourceStatusRow,
  GeoHeatmapResponse,
  IncrementalityResponse,
  PendingBoostApproval,
  PinAssortmentResponse,
  RefreshLiveSignalsResponse,
  RuleEvaluateSummary,
  SandboxCampaign,
  SevenPillarImpactResponse,
  SimulateSignalResponse,
  SystemHealthResponse,
  WebhookAuditItem,
  WebhookLogsResponse,
} from './types.ts';

async function requestJson<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(url, {
    ...init,
    headers: {
      Accept: 'application/json',
      ...(init?.body ? { 'Content-Type': 'application/json' } : {}),
      ...(init?.headers ?? {}),
    },
  });
  if (!res.ok) {
    let detail = `${res.status} ${res.statusText}`;
    try {
      const errBody = (await res.json()) as { detail?: string };
      if (errBody?.detail) detail = errBody.detail;
    } catch {
      // ignore json parse error
    }
    throw new Error(detail);
  }
  if (res.status === 204) return undefined as unknown as T;
  return (await res.json()) as T;
}

export const apiClient = {
  getSystemHealth: () => requestJson<SystemHealthResponse>('/api/v1/system/health'),

  getGeoHeatmap: (cityId: CityFilter, horizonOffsetH = 0) =>
    requestJson<GeoHeatmapResponse>(
      `/api/v1/geo/heatmap?city_id=${encodeURIComponent(cityId)}&horizon_offset_h=${encodeURIComponent(horizonOffsetH)}`
    ),

  getRules: (cityId: CityFilter) =>
    requestJson<{ rules: AdRule[] }>(`/api/v1/rules?city_id=${encodeURIComponent(cityId)}`),

  createRule: (payload: AdRuleCreatePayload) =>
    requestJson<AdRule>('/api/v1/rules', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),

  updateRule: (ruleId: string, patch: Partial<AdRule>) =>
    requestJson<AdRule>(`/api/v1/rules/${encodeURIComponent(ruleId)}`, {
      method: 'PATCH',
      body: JSON.stringify(patch),
    }),

  deleteRule: (ruleId: string) =>
    requestJson<void>(`/api/v1/rules/${encodeURIComponent(ruleId)}`, {
      method: 'DELETE',
    }),

  evaluateRules: () =>
    requestJson<RuleEvaluateSummary>('/api/v1/rules/evaluate', { method: 'POST' }),

  getApprovals: (cityId: CityFilter, status = 'PENDING') =>
    requestJson<{ items: PendingBoostApproval[] }>(
      `/api/v1/approvals?status=${encodeURIComponent(status)}&city_id=${encodeURIComponent(cityId)}`
    ),

  decideApproval: (approvalId: string, decision: 'APPROVE' | 'REJECT') =>
    requestJson<PendingBoostApproval>(
      `/api/v1/approvals/${encodeURIComponent(approvalId)}/decision`,
      {
        method: 'POST',
        body: JSON.stringify({ decision, decided_by: 'ts_command_operator' }),
      }
    ),

  getWebhookLogs: (params: {
    cityId: CityFilter;
    action: string;
    deliveryStatus: string;
    limit: number;
  }) =>
    requestJson<WebhookLogsResponse>(
      `/api/v1/webhooks/logs?city_id=${encodeURIComponent(params.cityId)}&action=${encodeURIComponent(params.action)}&delivery_status=${encodeURIComponent(params.deliveryStatus)}&limit=${params.limit}`
    ),

  replayWebhook: (logId: string) =>
    requestJson<WebhookAuditItem>('/api/v1/webhooks/replay', {
      method: 'POST',
      body: JSON.stringify({ log_id: logId }),
    }),

  getSandboxCampaigns: () =>
    requestJson<{ campaigns: SandboxCampaign[] }>('/api/v1/webhooks/sandbox-campaigns'),

  getIncrementality: (cityId: CityFilter, windowDays = 7) =>
    requestJson<IncrementalityResponse>(
      `/api/v1/analytics/incrementality?city_id=${encodeURIComponent(cityId)}&window_days=${windowDays}`
    ),

  getAssortmentRecommendations: (cityId: CityFilter) =>
    requestJson<{ city_id: string; count: number; items: PinAssortmentResponse[] }>(
      `/api/v1/assortment/recommendations?city_id=${encodeURIComponent(cityId)}`
    ),

  getPinSignals: (pinCode: string) =>
    requestJson<PinAssortmentResponse>(
      `/api/v1/assortment/signals/${encodeURIComponent(pinCode)}`
    ),

  getSevenPillarImpact: (pinCode: string) =>
    requestJson<SevenPillarImpactResponse>(
      `/api/v1/assortment/seven-pillar/${encodeURIComponent(pinCode)}`
    ),

  refreshLiveSignals: (pinCode?: string) =>
    requestJson<RefreshLiveSignalsResponse>('/api/v1/assortment/refresh-live-signals', {
      method: 'POST',
      body: JSON.stringify(pinCode ? { pin_code: pinCode } : {}),
    }),

  simulateSignal: (payload: {
    pin_code: string;
    preset_id?: string;
    target_section?: string;
    reset?: boolean;
  }) =>
    requestJson<SimulateSignalResponse>('/api/v1/assortment/simulate-signal', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),

  getDataSources: async (): Promise<DataSourceStatusRow[]> => {
    const raw = await requestJson<DataSourceStatusRow[] | { sources: DataSourceStatusRow[] }>(
      '/api/v1/assortment/data-sources'
    );
    return Array.isArray(raw) ? raw : raw.sources ?? [];
  },

  simulatePin: (payload: {
    pin_code: string;
    reset?: boolean;
    precip_mm?: number;
    apparent_temp_c?: number;
    us_aqi?: number;
    force_oos_category?: string;
  }) =>
    requestJson<{ status: string; pin_code: string }>('/api/v1/preview/simulate', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),

  getLaunchedCampaigns: () =>
    requestJson<{ items: import('./types.ts').LaunchedCampaign[] }>('/api/v1/campaigns/launched'),

  launchCampaign: (payload: {
    pin_code: string;
    campaign_name: string;
    primary_category: string;
    offer_title: string;
    creative_variant: 'A' | 'B';
    headline: string;
    daily_budget_inr: number;
    expected_net_profit_inr: number;
    channels: string[];
    reach_users: number;
    action?: 'LAUNCH' | 'PAUSE';
  }) =>
    requestJson<import('./types.ts').LaunchedCampaign>('/api/v1/campaigns/launch', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),
};

export function triggerDownload(filename: string, content: string, mime: string): void {
  const blob = new Blob([content], { type: mime });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}
