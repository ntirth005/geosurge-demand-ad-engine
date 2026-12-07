import { spawn, type ChildProcess } from 'node:child_process';
import express, { type Request, type Response } from 'express';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { GeoSurgeEngine } from './server/geosurgeEngine.ts';
import type { CityFilter } from './src/lib/types.ts';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const PORT = Number(process.env.PORT || 3000);
const ENGINE_INTERNAL_URL = (process.env.ENGINE_INTERNAL_URL || '').trim().replace(/\/$/, '');
const API_WRITE_KEY = process.env.API_WRITE_KEY || 'dev-write-key-change-me';
const PYTHON_BRIDGE_PORT = Number(process.env.PYTHON_BRIDGE_PORT || 3099);
const PYTHON_BRIDGE_URL = `http://127.0.0.1:${PYTHON_BRIDGE_PORT}`;

const app = express();
app.use(express.json({ limit: '2mb' }));

const localEngine = new GeoSurgeEngine(__dirname);
let pythonBridgeProc: ChildProcess | null = null;
let pythonBridgeReady = false;

async function startPythonStrategicBridge(): Promise<void> {
  if (ENGINE_INTERNAL_URL) return;
  try {
    const existing = await fetch(`${PYTHON_BRIDGE_URL}/api/v1/system/health`, {
      signal: AbortSignal.timeout(500),
    });
    if (existing.ok) {
      pythonBridgeReady = true;
      return;
    }
  } catch {
    // Not running yet; spawn preview_server.py on internal bridge port
  }

  pythonBridgeProc = spawn('python3', ['scripts/preview_server.py'], {
    cwd: __dirname,
    env: { ...process.env, PORT: String(PYTHON_BRIDGE_PORT) },
    stdio: ['ignore', 'pipe', 'pipe'],
  });

  pythonBridgeProc.on('exit', () => {
    pythonBridgeReady = false;
  });

  // Poll up to 4 seconds for Python bridge readiness
  for (let i = 0; i < 20; i += 1) {
    try {
      const res = await fetch(`${PYTHON_BRIDGE_URL}/api/v1/system/health`, {
        signal: AbortSignal.timeout(300),
      });
      if (res.ok) {
        pythonBridgeReady = true;
        return;
      }
    } catch {
      await new Promise((r) => setTimeout(r, 200));
    }
  }
}

async function tryProxyRequest(
  baseUrl: string,
  req: Request,
  res: Response,
  attachWriteKey = false
): Promise<boolean> {
  const targetUrl = `${baseUrl}${req.originalUrl}`;
  const headers: Record<string, string> = {
    Accept: 'application/json',
  };
  if (req.method !== 'GET' && req.method !== 'HEAD') {
    headers['Content-Type'] = 'application/json';
  }
  if (attachWriteKey && ['POST', 'PATCH', 'PUT', 'DELETE'].includes(req.method)) {
    headers['X-API-Key'] = API_WRITE_KEY;
  }

  try {
    const upstream = await fetch(targetUrl, {
      method: req.method,
      headers,
      body:
        req.method !== 'GET' && req.method !== 'HEAD'
          ? JSON.stringify(req.body ?? {})
          : undefined,
      signal: AbortSignal.timeout(12000),
    });
    const text = await upstream.text();
    res.status(upstream.status);
    res.setHeader('Content-Type', upstream.headers.get('content-type') || 'application/json');
    res.setHeader('Cache-Control', 'no-store');
    res.send(text);
    return true;
  } catch {
    return false;
  }
}

// 1. Optional Live FastAPI BFF Proxy (Doc 7 Security Rule: injects server-only X-API-Key)
app.use('/api/v1', async (req, res, next) => {
  if (!ENGINE_INTERNAL_URL) {
    next();
    return;
  }
  const proxied = await tryProxyRequest(ENGINE_INTERNAL_URL, req, res, true);
  if (!proxied) {
    next();
  }
});

// 2. Python Real Strategic Planner & 7-Factor Product Assortment Bridge
app.use(
  ['/api/v1/assortment', '/api/v1/strategy', '/api/v1/ingest/wms-inventory', '/api/v1/ingest/clickstream'],
  async (req, res, next) => {
    if (!pythonBridgeReady) {
      await startPythonStrategicBridge();
    }
    if (pythonBridgeReady) {
      const proxied = await tryProxyRequest(PYTHON_BRIDGE_URL, req, res, false);
      if (proxied) return;
    }
    next();
  }
);

// 3. Synchronized Weather/OOS Sandbox Simulation (updates BOTH Python assortment & TS causal/hysteresis engine)
app.post('/api/v1/preview/simulate', async (req, res) => {
  const body = req.body as {
    pin_code?: string;
    reset?: boolean;
    precip_mm?: number;
    apparent_temp_c?: number;
    us_aqi?: number;
    force_oos_category?: string;
  };
  const pinCode = String(body?.pin_code || '').trim();
  if (pinCode) {
    if (body.reset) {
      localEngine.setWeatherOverride(pinCode, null);
    } else if (
      body.precip_mm !== undefined ||
      body.apparent_temp_c !== undefined ||
      body.us_aqi !== undefined
    ) {
      localEngine.setWeatherOverride(pinCode, {
        precip_mm: body.precip_mm !== undefined ? Number(body.precip_mm) : undefined,
        apparent_temp_c:
          body.apparent_temp_c !== undefined ? Number(body.apparent_temp_c) : undefined,
        us_aqi: body.us_aqi !== undefined ? Number(body.us_aqi) : undefined,
      });
    }
  }

  if (!pythonBridgeReady) {
    await startPythonStrategicBridge();
  }
  if (pythonBridgeReady) {
    const proxied = await tryProxyRequest(PYTHON_BRIDGE_URL, req, res, false);
    if (proxied) return;
  }
  res.json({ status: body.reset ? 'reset' : 'updated', pin_code: pinCode });
});

// 4. Streamlit Real-Data Equivalent REST Endpoints (backed by TypeScript GeoSurgeEngine)
app.get('/api/v1/system/health', (_req, res) => {
  res.json(localEngine.getSystemHealth());
});

app.get('/api/v1/geo/heatmap', (req, res) => {
  const cityId = String(req.query.city_id || 'ALL').toUpperCase() as CityFilter;
  const horizonOffsetH = Number(req.query.horizon_offset_h || 0);
  res.json(localEngine.getGeoHeatmap(cityId, Number.isFinite(horizonOffsetH) ? horizonOffsetH : 0));
});

app.get('/api/v1/spikes/live', (req, res) => {
  const cityId = String(req.query.city_id || 'ALL').toUpperCase() as CityFilter;
  const minScore = Number(req.query.min_score || 0);
  const limit = Number(req.query.limit || 30);
  res.json(localEngine.getLiveSpikes(cityId, minScore, limit));
});

app.get('/api/v1/rules', (req, res) => {
  const cityId = String(req.query.city_id || 'ALL').toUpperCase() as CityFilter;
  const enabledOnly = String(req.query.enabled_only || 'false').toLowerCase() === 'true';
  res.json({ rules: localEngine.listRules(cityId, enabledOnly) });
});

app.post('/api/v1/rules', (req, res) => {
  try {
    const created = localEngine.createRule(req.body);
    res.status(201).json(created);
  } catch (err) {
    const e = err as Error & { status?: number };
    res.status(e.status || 422).json({ detail: e.message });
  }
});

app.patch('/api/v1/rules/:ruleId', (req, res) => {
  try {
    const updated = localEngine.updateRule(req.params.ruleId, req.body);
    res.json(updated);
  } catch (err) {
    const e = err as Error & { status?: number };
    res.status(e.status || 400).json({ detail: e.message });
  }
});

app.delete('/api/v1/rules/:ruleId', (req, res) => {
  try {
    localEngine.deleteRule(req.params.ruleId);
    res.status(204).end();
  } catch (err) {
    const e = err as Error & { status?: number };
    res.status(e.status || 400).json({ detail: e.message });
  }
});

app.post('/api/v1/rules/evaluate', (_req, res) => {
  res.json(localEngine.evaluateAllPins());
});

app.get('/api/v1/approvals', (req, res) => {
  const status = String(req.query.status || 'PENDING');
  const cityId = String(req.query.city_id || 'ALL').toUpperCase() as CityFilter;
  res.json({ items: localEngine.listApprovals(status, cityId) });
});

app.post('/api/v1/approvals/:approvalId/decision', (req, res) => {
  try {
    const decision = String(req.body?.decision || '').toUpperCase() as 'APPROVE' | 'REJECT';
    if (decision !== 'APPROVE' && decision !== 'REJECT') {
      res.status(400).json({ detail: 'decision must be APPROVE or REJECT' });
      return;
    }
    const decidedBy = String(req.body?.decided_by || 'ts_operator');
    res.json(localEngine.decideApproval(req.params.approvalId, decision, decidedBy));
  } catch (err) {
    const e = err as Error & { status?: number };
    res.status(e.status || 400).json({ detail: e.message });
  }
});

app.get('/api/v1/webhooks/logs', (req, res) => {
  res.json(
    localEngine.getWebhookLogs({
      cityId: String(req.query.city_id || 'ALL'),
      action: String(req.query.action || 'ALL'),
      deliveryStatus: String(req.query.delivery_status || 'ALL'),
      limit: Number(req.query.limit || 50),
    })
  );
});

app.post('/api/v1/webhooks/replay', (req, res) => {
  try {
    res.json(localEngine.replayWebhook(String(req.body?.log_id || '')));
  } catch (err) {
    const e = err as Error & { status?: number };
    res.status(e.status || 400).json({ detail: e.message });
  }
});

app.get('/api/v1/webhooks/sandbox-campaigns', (_req, res) => {
  res.json({ campaigns: localEngine.getSandboxCampaigns() });
});

app.get('/api/v1/analytics/incrementality', (req, res) => {
  const cityId = String(req.query.city_id || 'ALL').toUpperCase() as CityFilter;
  const windowDays = Number(req.query.window_days || 7);
  res.json(localEngine.getIncrementality(cityId, windowDays));
});

app.get('/api/v1/campaigns/launched', (_req, res) => {
  res.json({ items: localEngine.listLaunchedCampaigns() });
});

app.post('/api/v1/campaigns/launch', (req, res) => {
  try {
    const launched = localEngine.launchPinCampaign(req.body);
    res.status(201).json(launched);
  } catch (err) {
    const e = err as Error & { status?: number };
    res.status(e.status || 400).json({ detail: e.message });
  }
});

// 5. Frontend Serving (Vite dev middleware or static dist/)
async function setupFrontendAndListen(): Promise<void> {
  await startPythonStrategicBridge();

  const isProd = process.env.NODE_ENV === 'production';
  if (!isProd) {
    const { createServer: createViteServer } = await import('vite');
    const vite = await createViteServer({
      server: { middlewareMode: true, hmr: false },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distDir = path.join(__dirname, 'dist');
    app.use(express.static(distDir));
    app.get('/{*splat}', (_req, res) => {
      res.sendFile(path.join(distDir, 'index.html'));
    });
  }

  const server = app.listen(PORT, '0.0.0.0', () => {
    console.log(
      `GeoSurge TypeScript Command Center listening on http://0.0.0.0:${PORT} (pythonBridge=${pythonBridgeReady ? 'active' : 'off'}, proxy=${ENGINE_INTERNAL_URL || 'local'})`
    );
  });

  const cleanup = () => {
    if (pythonBridgeProc && !pythonBridgeProc.killed) {
      pythonBridgeProc.kill('SIGTERM');
    }
    server.close();
  };
  process.on('SIGINT', () => {
    cleanup();
    process.exit(0);
  });
  process.on('SIGTERM', () => {
    cleanup();
    process.exit(0);
  });
}

setupFrontendAndListen();
