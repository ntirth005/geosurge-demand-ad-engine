"""Zero-dependency Python 3.11 dev/preview server for GeoSurge on port 3000.

Serves:
  1. Real REST endpoints backed directly by `shared/product_assortment.py` and `shared/pincodes.json`
     (`/api/v1/assortment/*`, `/api/v1/ingest/{wms-inventory,clickstream}`, `/api/v1/system/health`).
  2. An interactive Hyper-Local Product Range & 7-Factor Signal Fusion Command Center at `/`
     with live scenario simulation (rain / heat / AQI / OOS) and streamlined CSV/JSON exports.

Runs strictly on the Python 3.11 standard library so AI Studio's preview container
(`npm run dev` on port 3000) boots instantaneously without Docker or external packages.
"""

from __future__ import annotations

import json
import os
import sys
import threading
import time
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

# Ensure repo root is importable regardless of working directory
REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from shared import load_pincodes_by_code, load_pincodes_raw as load_pincodes  # noqa: E402
from shared.product_assortment import (  # noqa: E402
    DATA_SOURCE_AVAILABILITY,
    PRODUCT_CATALOG,
    SKU_CATEGORIES,
    SKU_SUBGROUPS,
    generate_synthetic_wms_inventory,
    score_product_ranges_for_pin,
)

# Live in-memory TTL override stores (mirroring engine/services/assortment_service.py)
_LOCK = threading.Lock()
_WMS_OVERRIDES: dict[str, tuple[float, list[dict[str, Any]]]] = {}
_CLICKSTREAM_OVERRIDES: dict[str, tuple[float, dict[str, Any]]] = {}
_WEATHER_OVERRIDES: dict[str, dict[str, float]] = {}
_TTL_SECONDS = 3600.0

DEFAULT_WEATHER_BY_CITY: dict[str, dict[str, float]] = {
    "BOM": {"precip_mm": 14.5, "apparent_temp_c": 29.0, "us_aqi": 78.0},
    "BLR": {"precip_mm": 6.2, "apparent_temp_c": 24.5, "us_aqi": 68.0},
    "DEL": {"precip_mm": 0.0, "apparent_temp_c": 37.5, "us_aqi": 245.0},
}


def _get_live_wms(pin_code: str) -> list[dict[str, Any]] | None:
    with _LOCK:
        entry = _WMS_OVERRIDES.get(pin_code)
        if not entry:
            return None
        expires_at, rows = entry
        if time.time() > expires_at:
            _WMS_OVERRIDES.pop(pin_code, None)
            return None
        return rows


def _get_live_clickstream(pin_code: str) -> dict[str, Any] | None:
    with _LOCK:
        entry = _CLICKSTREAM_OVERRIDES.get(pin_code)
        if not entry:
            return None
        expires_at, payload = entry
        if time.time() > expires_at:
            _CLICKSTREAM_OVERRIDES.pop(pin_code, None)
            return None
        return payload


def _get_weather_for_pin(pin_code: str, city_id: str) -> dict[str, float]:
    with _LOCK:
        custom = _WEATHER_OVERRIDES.get(pin_code)
        if custom:
            return dict(custom)
    return dict(DEFAULT_WEATHER_BY_CITY.get(city_id, {"precip_mm": 2.0, "apparent_temp_c": 30.0, "us_aqi": 95.0}))


def _evaluate_pin(pin_code: str, *, include_skus: bool = False) -> dict[str, Any]:
    by_code = load_pincodes_by_code()
    meta = by_code.get(pin_code)
    if not meta:
        raise KeyError(f"Unknown pin_code: {pin_code}")
    city_id = str(meta["city_id"])
    now_utc = datetime.now(timezone.utc)
    weather = _get_weather_for_pin(pin_code, city_id)
    live_wms = _get_live_wms(pin_code)
    live_click = _get_live_clickstream(pin_code)

    result = score_product_ranges_for_pin(
        pin_code=pin_code,
        city_id=city_id,
        now_utc=now_utc,
        precip_mm=weather["precip_mm"],
        apparent_temp_c=weather["apparent_temp_c"],
        us_aqi=weather["us_aqi"],
        wms_inventory=live_wms,
        clickstream_signal=live_click,
    )
    result["zone_name"] = meta["zone_name"]
    result["cohort"] = meta["cohort"]
    result["lat"] = meta["lat"]
    result["lon"] = meta["lon"]
    if include_skus:
        result["wms_inventory_skus"] = (
            live_wms
            if live_wms is not None
            else generate_synthetic_wms_inventory(pin_code, city_id, now_utc)
        )
    return result


def _data_sources_payload() -> list[dict[str, Any]]:
    has_live_wms = bool(_WMS_OVERRIDES)
    has_live_click = bool(_CLICKSTREAM_OVERRIDES)
    out: list[dict[str, Any]] = []
    for src in DATA_SOURCE_AVAILABILITY:
        item = dict(src)
        env_keys = src.get("env_keys") or []
        if src["factor_id"] == "weather_aqi":
            item["active_mode"] = "LIVE_FREE_NO_KEY (Open-Meteo)"
        elif src["factor_id"] == "wms_inventory":
            item["active_mode"] = "LIVE_WEBHOOK_OVERRIDE" if has_live_wms else "SYNTHETIC_DARK_STORE_WMS"
        elif src["factor_id"] == "app_clickstream":
            item["active_mode"] = "LIVE_WEBHOOK_OVERRIDE" if has_live_click else "SYNTHETIC_CLICKSTREAM"
        elif src["factor_id"] == "pos_market_basket":
            item["active_mode"] = "SYNTHETIC_1P_BASKET_MINER"
        elif env_keys and any(os.getenv(k, "").strip() for k in env_keys):
            item["active_mode"] = "LIVE_API_CONFIGURED"
        else:
            item["active_mode"] = "SYNTHETIC_CURATED_FALLBACK"
        out.append(item)
    return out


INDEX_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>GeoSurge — Multi-Factor Product Assortment & Signal Fusion</title>
  <meta name="description" content="Hyper-local 7-factor quick-commerce demand & 13x39 SKU subgroup assortment command center across BLR, BOM, and DEL." />
  <style>
    :root {
      --bg: #f6f7f9;
      --surface: #ffffff;
      --surface-subtle: #f1f3f6;
      --border: #dfe3ea;
      --border-strong: #c7ceda;
      --ink: #111827;
      --ink-muted: #4b5563;
      --ink-soft: #6b7280;
      --accent: #0f4c81;
      --accent-hover: #0a3760;
      --accent-soft: #e8f1fa;
      --ok: #157347;
      --ok-bg: #e7f6ee;
      --warn: #b45309;
      --warn-bg: #fef3c7;
      --danger: #b91c1c;
      --danger-bg: #fee2e2;
      --c-weather: #2563eb;
      --c-sports: #d97706;
      --c-traffic: #dc2626;
      --c-click: #0d9488;
      --c-basket: #7c3aed;
      --c-nearby: #db2777;
      --c-wms: #16a34a;
      --radius: 10px;
      --font: -apple-system, BlinkMacSystemFont, "Segoe UI", Inter, Roboto, sans-serif;
      --mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: var(--font);
      background: var(--bg);
      color: var(--ink);
      line-height: 1.45;
      -webkit-font-smoothing: antialiased;
    }
    .topbar {
      background: var(--surface);
      border-bottom: 1px solid var(--border);
      position: sticky;
      top: 0;
      z-index: 20;
    }
    .topbar-inner {
      max-width: 1380px;
      margin: 0 auto;
      padding: 14px 24px;
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 14px;
    }
    .brand {
      display: flex;
      align-items: center;
      gap: 12px;
    }
    .brand-mark {
      width: 34px;
      height: 34px;
      border-radius: 8px;
      background: var(--accent);
      color: #fff;
      font-weight: 700;
      font-size: 16px;
      display: grid;
      place-items: center;
      letter-spacing: -0.02em;
    }
    .brand h1 {
      margin: 0;
      font-size: 17px;
      font-weight: 700;
      letter-spacing: -0.02em;
    }
    .brand p {
      margin: 0;
      font-size: 12px;
      color: var(--ink-soft);
    }
    .controls {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 10px;
    }
    select, button {
      font-family: inherit;
      font-size: 13px;
      border-radius: 7px;
      border: 1px solid var(--border-strong);
      background: var(--surface);
      color: var(--ink);
      padding: 7px 11px;
      cursor: pointer;
    }
    select:focus, button:focus { outline: 2px solid var(--accent); outline-offset: 1px; }
    .btn-primary {
      background: var(--accent);
      color: #fff;
      border-color: var(--accent);
      font-weight: 600;
    }
    .btn-primary:hover { background: var(--accent-hover); }
    .btn-subtle {
      background: var(--surface);
      color: var(--ink);
      font-weight: 500;
    }
    .btn-subtle:hover { background: var(--surface-subtle); }
    .container {
      max-width: 1380px;
      margin: 0 auto;
      padding: 20px 24px 48px;
      display: flex;
      flex-direction: column;
      gap: 18px;
    }
    .kpi-grid {
      display: grid;
      grid-template-columns: repeat(4, minmax(0, 1fr));
      gap: 14px;
    }
    .card {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 16px 18px;
    }
    .kpi-label {
      font-size: 11px;
      font-weight: 600;
      text-transform: uppercase;
      letter-spacing: 0.05em;
      color: var(--ink-soft);
      margin-bottom: 6px;
    }
    .kpi-value {
      font-size: 20px;
      font-weight: 700;
      letter-spacing: -0.02em;
      font-variant-numeric: tabular-nums;
    }
    .kpi-sub {
      margin-top: 4px;
      font-size: 12px;
      color: var(--ink-muted);
    }
    .toolbar-row {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
    }
    .sim-strip {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 14px;
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 12px 16px;
    }
    .sim-group {
      display: flex;
      align-items: center;
      gap: 8px;
      font-size: 12px;
      color: var(--ink-muted);
    }
    .sim-group strong {
      color: var(--ink);
      font-variant-numeric: tabular-nums;
      min-width: 44px;
    }
    input[type="range"] { width: 100px; accent-color: var(--accent); }
    .tabs {
      display: flex;
      flex-wrap: wrap;
      gap: 6px;
      border-bottom: 1px solid var(--border);
      padding-bottom: 8px;
    }
    .tab-btn {
      border: 1px solid transparent;
      background: transparent;
      color: var(--ink-muted);
      font-weight: 600;
      padding: 7px 12px;
      border-radius: 7px;
    }
    .tab-btn.active {
      background: var(--accent-soft);
      color: var(--accent);
      border-color: #c5dcf3;
    }
    .panel { display: none; }
    .panel.active { display: block; }
    .section-title {
      margin: 0 0 10px;
      font-size: 15px;
      font-weight: 700;
      letter-spacing: -0.01em;
    }
    .legend {
      display: flex;
      flex-wrap: wrap;
      gap: 12px;
      font-size: 12px;
      color: var(--ink-muted);
      margin-bottom: 12px;
    }
    .legend-item { display: inline-flex; align-items: center; gap: 5px; }
    .swatch { width: 10px; height: 10px; border-radius: 2px; display: inline-block; }
    .bar-chart { display: flex; flex-direction: column; gap: 7px; }
    .bar-row {
      display: grid;
      grid-template-columns: 220px 1fr 56px;
      align-items: center;
      gap: 10px;
      font-size: 12px;
    }
    .bar-label {
      font-family: var(--mono);
      font-size: 11px;
      color: var(--ink);
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }
    .bar-track {
      height: 16px;
      background: var(--surface-subtle);
      border-radius: 4px;
      display: flex;
      overflow: hidden;
    }
    .bar-seg { height: 100%; transition: width 0.2s ease; }
    .bar-score {
      text-align: right;
      font-family: var(--mono);
      font-weight: 700;
      font-variant-numeric: tabular-nums;
    }
    .table-wrap {
      overflow-x: auto;
      border: 1px solid var(--border);
      border-radius: 8px;
    }
    table {
      width: 100%;
      border-collapse: collapse;
      font-size: 12.5px;
      background: var(--surface);
    }
    th, td {
      padding: 9px 11px;
      text-align: left;
      border-bottom: 1px solid var(--border);
      vertical-align: top;
    }
    th {
      background: var(--surface-subtle);
      font-size: 11px;
      font-weight: 700;
      text-transform: uppercase;
      letter-spacing: 0.04em;
      color: var(--ink-muted);
      white-space: nowrap;
    }
    tr:last-child td { border-bottom: none; }
    .mono { font-family: var(--mono); font-size: 11.5px; }
    .num { text-align: right; font-variant-numeric: tabular-nums; }
    .tag {
      display: inline-block;
      padding: 2px 7px;
      border-radius: 4px;
      font-size: 11px;
      font-weight: 600;
      font-family: var(--mono);
      white-space: nowrap;
    }
    .tag-ok { background: var(--ok-bg); color: var(--ok); }
    .tag-warn { background: var(--warn-bg); color: var(--warn); }
    .tag-danger { background: var(--danger-bg); color: var(--danger); }
    .tag-info { background: var(--accent-soft); color: var(--accent); }
    .tag-neutral { background: var(--surface-subtle); color: var(--ink-muted); }
    .grid-3 {
      display: grid;
      grid-template-columns: repeat(3, minmax(0, 1fr));
      gap: 14px;
    }
    .grid-2 {
      display: grid;
      grid-template-columns: repeat(2, minmax(0, 1fr));
      gap: 14px;
    }
    .export-bar {
      display: flex;
      flex-wrap: wrap;
      gap: 8px;
      align-items: center;
    }
    @media (max-width: 960px) {
      .kpi-grid, .grid-3, .grid-2 { grid-template-columns: 1fr; }
      .bar-row { grid-template-columns: 150px 1fr 48px; }
    }
  </style>
</head>
<body>
  <header class="topbar">
    <div class="topbar-inner">
      <div class="brand">
        <div class="brand-mark">GS</div>
        <div>
          <h1>GeoSurge Command Center</h1>
          <p>7-Factor Hyper-Local Assortment Engine · 13 Categories × 39 Subcategories · BLR / BOM / DEL</p>
        </div>
      </div>
      <div class="controls">
        <select id="cityFilter" aria-label="Metro Filter">
          <option value="ALL">All Metros (30 Pins)</option>
          <option value="BOM">Mumbai (BOM)</option>
          <option value="BLR">Bengaluru (BLR)</option>
          <option value="DEL">Delhi NCR (DEL)</option>
        </select>
        <select id="pinSelect" aria-label="Pin Code Selector"></select>
        <button id="btnExportPinCsv" class="btn-subtle" type="button">Export Pin CSV</button>
        <button id="btnExportJson" class="btn-primary" type="button">Export Ad-Ready JSON</button>
        <button id="btnExportMetroCsv" class="btn-subtle" type="button">Export Metro CSV</button>
      </div>
    </div>
  </header>

  <main class="container">
    <section class="kpi-grid" aria-label="Pin Key Metrics">
      <div class="card">
        <div class="kpi-label">Primary Product Range (sku_theme)</div>
        <div class="kpi-value" id="kpiPrimaryRange">—</div>
        <div class="kpi-sub" id="kpiPrimarySubgroup">Subgroup: —</div>
      </div>
      <div class="card">
        <div class="kpi-label">Recommended Marketing Action</div>
        <div class="kpi-value" id="kpiAction">—</div>
        <div class="kpi-sub" id="kpiCohort">Cohort: —</div>
      </div>
      <div class="card">
        <div class="kpi-label">Road Traffic & Rider ETA</div>
        <div class="kpi-value" id="kpiTraffic">—</div>
        <div class="kpi-sub" id="kpiTrafficSub">—</div>
      </div>
      <div class="card">
        <div class="kpi-label">Dark-Store WMS Guard (39 SKUs)</div>
        <div class="kpi-value" id="kpiWms">—</div>
        <div class="kpi-sub" id="kpiWmsSub">—</div>
      </div>
    </section>

    <section class="sim-strip" aria-label="Live Scenario Simulator">
      <strong style="font-size:12px;text-transform:uppercase;letter-spacing:0.04em;color:var(--accent);">Live Signal Sandbox</strong>
      <label class="sim-group">Rain (mm)
        <input id="simRain" type="range" min="0" max="25" step="0.5" value="14.5" />
        <strong id="simRainVal">14.5</strong>
      </label>
      <label class="sim-group">Temp (°C)
        <input id="simTemp" type="range" min="16" max="44" step="0.5" value="29" />
        <strong id="simTempVal">29.0</strong>
      </label>
      <label class="sim-group">US AQI
        <input id="simAqi" type="range" min="35" max="420" step="5" value="78" />
        <strong id="simAqiVal">78</strong>
      </label>
      <button id="btnApplySim" class="btn-primary" type="button">Apply Signal Override</button>
      <button id="btnSimulateOos" class="btn-subtle" type="button">Simulate Top-Range OOS</button>
      <button id="btnResetSim" class="btn-subtle" type="button">Reset Pin Overrides</button>
    </section>

    <section class="card">
      <div class="toolbar-row" style="margin-bottom:8px;">
        <h2 class="section-title" id="chartTitle" style="margin:0;">7-Factor Product Range Attribution (13 Categories)</h2>
        <span class="mono" style="color:var(--ink-soft);" id="evalTimestamp">UTC —</span>
      </div>
      <div class="legend">
        <span class="legend-item"><span class="swatch" style="background:var(--c-weather)"></span>Weather/AQI</span>
        <span class="legend-item"><span class="swatch" style="background:var(--c-sports)"></span>Sports</span>
        <span class="legend-item"><span class="swatch" style="background:var(--c-traffic)"></span>Road Traffic</span>
        <span class="legend-item"><span class="swatch" style="background:var(--c-click)"></span>App Clickstream</span>
        <span class="legend-item"><span class="swatch" style="background:var(--c-basket)"></span>POS Basket</span>
        <span class="legend-item"><span class="swatch" style="background:var(--c-nearby)"></span>Nearby POIs/Holiday</span>
        <span class="legend-item"><span class="swatch" style="background:var(--c-wms)"></span>WMS Stock/Margin</span>
      </div>
      <div class="bar-chart" id="attributionChart"></div>
    </section>

    <section class="card">
      <div class="tabs" role="tablist">
        <button class="tab-btn active" data-tab="ranges" type="button">13 Categories &amp; 39 Subgroups</button>
        <button class="tab-btn" data-tab="baskets" type="button">POS Market Basket Bundles</button>
        <button class="tab-btn" data-tab="clickstream" type="button">App Search &amp; Clickstream</button>
        <button class="tab-btn" data-tab="external" type="button">Sports, Traffic &amp; Nearby POIs</button>
        <button class="tab-btn" data-tab="wms" type="button">Dark-Store WMS Stock (39)</button>
        <button class="tab-btn" data-tab="sources" type="button">7-Factor API Availability</button>
      </div>

      <div id="tab-ranges" class="panel active" style="margin-top:14px;">
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Category (sku_theme)</th>
                <th class="num">Score</th>
                <th class="num">Margin</th>
                <th>Action</th>
                <th>WMS Gate</th>
                <th>Top Subcategory (sku_subgroup)</th>
                <th>Hero Variations</th>
                <th>Suggested Ad Headline</th>
              </tr>
            </thead>
            <tbody id="rangesTbody"></tbody>
          </table>
        </div>
        <div style="margin-top:16px;">
          <div class="toolbar-row" style="margin-bottom:8px;">
            <h3 class="section-title" style="margin:0;">Subcategory &amp; Variation Drilldown</h3>
            <select id="categoryDrillSelect" aria-label="Inspect Category"></select>
          </div>
          <div class="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Subcategory (sku_subgroup)</th>
                  <th>SKU ID</th>
                  <th>Product Range</th>
                  <th>Variations (Flavor / Size / Type)</th>
                  <th class="num">Margin %</th>
                  <th class="num">Avail Qty</th>
                  <th>Stock Status</th>
                </tr>
              </thead>
              <tbody id="subgroupsTbody"></tbody>
            </table>
          </div>
        </div>
      </div>

      <div id="tab-baskets" class="panel" style="margin-top:14px;">
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Antecedent SKU</th>
                <th>Consequent SKU</th>
                <th>Category Pair</th>
                <th class="num">Support</th>
                <th class="num">Confidence</th>
                <th class="num">Lift</th>
              </tr>
            </thead>
            <tbody id="basketsTbody"></tbody>
          </table>
        </div>
      </div>

      <div id="tab-clickstream" class="panel" style="margin-top:14px;">
        <div class="grid-2">
          <div>
            <h3 class="section-title">Trending Local App Searches (15m)</h3>
            <div class="table-wrap">
              <table>
                <thead>
                  <tr><th>Query</th><th>Category</th><th class="num">Searches</th><th class="num">Velocity Lift</th><th class="num">ATC %</th></tr>
                </thead>
                <tbody id="trendingTbody"></tbody>
              </table>
            </div>
          </div>
          <div>
            <h3 class="section-title">Zero-Result Unmet Demand Queries</h3>
            <div class="table-wrap">
              <table>
                <thead>
                  <tr><th>Unmet Query</th><th>Category</th><th class="num">Misses (15m)</th><th>Opportunity</th></tr>
                </thead>
                <tbody id="zeroResultTbody"></tbody>
              </table>
            </div>
          </div>
        </div>
      </div>

      <div id="tab-external" class="panel" style="margin-top:14px;">
        <div class="grid-3">
          <div>
            <h3 class="section-title">Official Sports Schedule</h3>
            <div class="table-wrap">
              <table>
                <thead><tr><th>Match</th><th>Phase</th><th class="num">Impact</th></tr></thead>
                <tbody id="sportsTbody"></tbody>
              </table>
            </div>
          </div>
          <div>
            <h3 class="section-title">Road Traffic Telemetry</h3>
            <div class="table-wrap">
              <table>
                <thead><tr><th>Metric</th><th class="num">Value</th></tr></thead>
                <tbody id="trafficTbody"></tbody>
              </table>
            </div>
          </div>
          <div>
            <h3 class="section-title">Nearby Venues, Events &amp; POIs</h3>
            <div class="table-wrap">
              <table>
                <thead><tr><th>Venue / POI</th><th>Type</th><th class="num">Dist (km)</th><th class="num">Crowd</th></tr></thead>
                <tbody id="poisTbody"></tbody>
              </table>
            </div>
          </div>
        </div>
      </div>

      <div id="tab-wms" class="panel" style="margin-top:14px;">
        <div class="toolbar-row" style="margin-bottom:10px;">
          <h3 class="section-title" style="margin:0;">Dark-Store 39-Subgroup Inventory Ledger</h3>
          <select id="wmsCategoryFilter" aria-label="Filter WMS Category">
            <option value="ALL">All 13 Categories</option>
          </select>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>SKU ID</th>
                <th>Category</th>
                <th>Subcategory</th>
                <th>Variations</th>
                <th class="num">Avail</th>
                <th class="num">Cover (d)</th>
                <th class="num">Expiry (h)</th>
                <th class="num">Margin %</th>
                <th>Status</th>
              </tr>
            </thead>
            <tbody id="wmsTbody"></tbody>
          </table>
        </div>
      </div>

      <div id="tab-sources" class="panel" style="margin-top:14px;">
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Signal Factor</th>
                <th>Active Mode</th>
                <th>Availability</th>
                <th>Kafka Topic</th>
                <th>Free Tier / Fallback</th>
              </tr>
            </thead>
            <tbody id="sourcesTbody"></tbody>
          </table>
        </div>
      </div>
    </section>
  </main>

  <script>
    const state = {
      city: "ALL",
      metroItems: [],
      detail: null,
      sources: [],
    };

    const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (m) => ({
      "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"
    }[m]));

    const statusTag = (val) => {
      const s = String(val || "");
      let cls = "tag-neutral";
      if (["AGGRESSIVE_BOOST", "BOOST_OVERSTOCK_NEAR_EXPIRY", "HEALTHY_STOCK", "IN_STOCK", "OVERSTOCK_NEAR_EXPIRY"].includes(s)) cls = "tag-ok";
      else if (["TARGETED_CROSS_SELL", "THROTTLED_LOW_STOCK", "LOW_STOCK"].includes(s)) cls = "tag-warn";
      else if (["SUPPRESS_AD_OOS", "SUPPRESSED_OUT_OF_STOCK", "OUT_OF_STOCK"].includes(s)) cls = "tag-danger";
      else if (s.startsWith("LIVE")) cls = "tag-info";
      return `<span class="tag ${cls}">${esc(s)}</span>`;
    };

    async function fetchJson(url, opts) {
      const res = await fetch(url, opts);
      if (!res.ok) throw new Error(`${res.status} ${res.statusText}`);
      return res.json();
    }

    function downloadFile(filename, content, mime) {
      const blob = new Blob([content], { type: mime });
      const a = document.createElement("a");
      a.href = URL.createObjectURL(blob);
      a.download = filename;
      document.body.appendChild(a);
      a.click();
      a.remove();
      setTimeout(() => URL.revokeObjectURL(a.href), 1000);
    }

    function toCsv(rows) {
      if (!rows.length) return "";
      const cols = Object.keys(rows[0]);
      const cell = (v) => {
        const str = String(v ?? "");
        return /[",\n]/.test(str) ? `"${str.replace(/"/g, '""')}"` : str;
      };
      return [cols.join(","), ...rows.map((r) => cols.map((c) => cell(r[c])).join(","))].join("\n");
    }

    function renderDetail() {
      const d = state.detail;
      if (!d) return;
      const sig = d.signals || {};
      const w = sig.weather_aqi || {};
      const tr = sig.road_traffic || {};
      const wmsSum = sig.wms_summary || {};
      const recs = d.recommendations || [];

      document.getElementById("kpiPrimaryRange").textContent = String(d.recommended_primary_range || "—").replace(/_/g, " ");
      document.getElementById("kpiPrimarySubgroup").textContent = `Subgroup: ${String(d.recommended_primary_subgroup || "—").replace(/_/g, " ")}`;
      document.getElementById("kpiAction").innerHTML = statusTag(d.recommended_marketing_action);
      document.getElementById("kpiCohort").textContent = `${d.zone_name} (${d.pin_code}) · ${d.city_id} · Cohort: ${d.cohort}`;
      document.getElementById("kpiTraffic").textContent = tr.traffic_level || "—";
      document.getElementById("kpiTrafficSub").textContent = `+${tr.estimated_rider_delay_min || 0} min rider delay · ${tr.current_speed_kmh || 0} km/h`;
      document.getElementById("kpiWms").textContent = `${wmsSum.overstock_near_expiry_skus || 0} Near-Expiry`;
      document.getElementById("kpiWmsSub").textContent = `${wmsSum.out_of_stock_skus || 0} OOS blocked · ${wmsSum.low_stock_skus || 0} low stock`;
      document.getElementById("chartTitle").textContent = `7-Factor Product Range Attribution (13 Categories) — ${d.zone_name} (${d.pin_code})`;
      document.getElementById("evalTimestamp").textContent = `UTC ${d.evaluated_at_utc}`;

      // Sync sliders to current pin weather
      document.getElementById("simRain").value = w.precip_mm ?? 0;
      document.getElementById("simRainVal").textContent = Number(w.precip_mm ?? 0).toFixed(1);
      document.getElementById("simTemp").value = w.apparent_temp_c ?? 28;
      document.getElementById("simTempVal").textContent = Number(w.apparent_temp_c ?? 28).toFixed(1);
      document.getElementById("simAqi").value = w.us_aqi ?? 80;
      document.getElementById("simAqiVal").textContent = String(w.us_aqi ?? 80);

      // Attribution bars
      const chart = document.getElementById("attributionChart");
      const factorCols = [
        ["weather_aqi", "var(--c-weather)"],
        ["sports_schedule", "var(--c-sports)"],
        ["road_traffic", "var(--c-traffic)"],
        ["app_clickstream", "var(--c-click)"],
        ["pos_market_basket", "var(--c-basket)"],
        ["nearby_events_pois", "var(--c-nearby)"],
        ["wms_inventory_adj", "var(--c-wms)"],
      ];
      chart.innerHTML = recs.map((r) => {
        const bd = r.factor_breakdown || {};
        const segs = r.wms_gate_status === "SUPPRESSED_OUT_OF_STOCK"
          ? `<div class="bar-seg" style="width:100%;background:#fecaca;" title="Suppressed: Out of Stock"></div>`
          : factorCols.map(([k, color]) => {
              const val = Math.max(0, Number(bd[k] || 0));
              return val > 0 ? `<div class="bar-seg" style="width:${Math.min(100, val)}%;background:${color}" title="${k}: +${val}"></div>` : "";
            }).join("");
        return `<div class="bar-row">
          <div class="bar-label" title="${esc(r.sku_category)}">${esc(r.sku_category)}</div>
          <div class="bar-track">${segs}</div>
          <div class="bar-score">${Number(r.composite_score).toFixed(1)}</div>
        </div>`;
      }).join("");

      // Ranked 13 categories table
      document.getElementById("rangesTbody").innerHTML = recs.map((r) => {
        const topSg = (r.top_subgroups || [])[0] || {};
        return `<tr>
          <td class="mono"><strong>${esc(r.sku_category)}</strong></td>
          <td class="num"><strong>${Number(r.composite_score).toFixed(1)}</strong></td>
          <td class="num">${Number(r.avg_margin_pct || 0).toFixed(1)}%</td>
          <td>${statusTag(r.marketing_action)}</td>
          <td>${statusTag(r.wms_gate_status)}</td>
          <td class="mono">${esc(topSg.sku_subgroup || "—")}</td>
          <td>${esc((topSg.variations || []).join(" · "))}</td>
          <td>${esc(r.suggested_ad_headline || "")}</td>
        </tr>`;
      }).join("");

      // Subgroup drilldown selector
      const catSel = document.getElementById("categoryDrillSelect");
      const prevCat = catSel.value;
      catSel.innerHTML = recs.map((r) => `<option value="${esc(r.sku_category)}">${esc(r.sku_category)}</option>`).join("");
      if (prevCat && recs.some((r) => r.sku_category === prevCat)) catSel.value = prevCat;
      renderSubgroupDrilldown();

      // Market Basket table
      const rules = (sig.pos_market_basket || {}).top_rules || [];
      document.getElementById("basketsTbody").innerHTML = rules.map((b) => `<tr>
        <td>${esc(b.antecedent_name)} <span class="mono" style="color:var(--ink-soft)">(${esc(b.antecedent_sku)})</span></td>
        <td>${esc(b.consequent_name)} <span class="mono" style="color:var(--ink-soft)">(${esc(b.consequent_sku)})</span></td>
        <td class="mono">${esc(b.antecedent_category)} → ${esc(b.consequent_category)}</td>
        <td class="num">${(Number(b.support) * 100).toFixed(1)}%</td>
        <td class="num">${(Number(b.confidence) * 100).toFixed(1)}%</td>
        <td class="num"><strong>${Number(b.lift).toFixed(2)}x</strong></td>
      </tr>`).join("") || `<tr><td colspan="6">No association rules met support thresholds.</td></tr>`;

      // Clickstream tables
      const cs = sig.app_clickstream || {};
      document.getElementById("trendingTbody").innerHTML = (cs.trending_queries || []).map((q) => `<tr>
        <td><strong>${esc(q.query)}</strong></td>
        <td class="mono">${esc(q.sku_category)}</td>
        <td class="num">${q.searches_15m}</td>
        <td class="num">${Number(q.velocity_lift).toFixed(2)}x</td>
        <td class="num">${(Number(q.add_to_cart_rate) * 100).toFixed(1)}%</td>
      </tr>`).join("");
      document.getElementById("zeroResultTbody").innerHTML = (cs.zero_result_queries || []).map((q) => `<tr>
        <td><strong>${esc(q.query)}</strong></td>
        <td class="mono">${esc(q.sku_category)}</td>
        <td class="num">${q.misses_15m}</td>
        <td>${esc(q.actionable_gap || "Assortment gap")}</td>
      </tr>`).join("");

      // Sports, Traffic, POIs
      const matches = (sig.sports_schedule || {}).active_matches || [];
      document.getElementById("sportsTbody").innerHTML = matches.map((m) => `<tr>
        <td><strong>${esc(m.match_name)}</strong><div style="font-size:11px;color:var(--ink-soft)">${esc(m.league || "")} · ${esc(m.venue || "")}</div></td>
        <td>${statusTag(m.phase)}</td>
        <td class="num">${Number(m.effective_intensity).toFixed(2)}</td>
      </tr>`).join("") || `<tr><td colspan="3">No active or upcoming matches in window.</td></tr>`;

      document.getElementById("trafficTbody").innerHTML = [
        ["Data Source", tr.data_source || "—"],
        ["Traffic Level", tr.traffic_level || "—"],
        ["Current Speed", `${tr.current_speed_kmh || 0} km/h`],
        ["Free-Flow Speed", `${tr.free_flow_speed_kmh || 0} km/h`],
        ["Congestion Index", Number(tr.congestion_index || 0).toFixed(2)],
        ["Travel Time Ratio", `${Number(tr.travel_time_ratio || 1).toFixed(2)}x`],
        ["Rider Delay", `+${tr.estimated_rider_delay_min || 0} min`],
      ].map(([k, v]) => `<tr><td>${esc(k)}</td><td class="num mono">${esc(v)}</td></tr>`).join("");

      const pois = (sig.nearby_events_pois || {}).nearby_pois || [];
      document.getElementById("poisTbody").innerHTML = pois.map((p) => `<tr>
        <td><strong>${esc(p.poi_name)}</strong></td>
        <td class="mono">${esc(p.poi_type)}</td>
        <td class="num">${Number(p.distance_km).toFixed(1)}</td>
        <td class="num">${Number(p.crowd_index).toFixed(2)}</td>
      </tr>`).join("");

      // WMS Filter & Table
      const wmsFilter = document.getElementById("wmsCategoryFilter");
      const prevWmsCat = wmsFilter.value || "ALL";
      const allCats = [...new Set((d.wms_inventory_skus || []).map((s) => s.sku_category))].sort();
      wmsFilter.innerHTML = `<option value="ALL">All 13 Categories (${(d.wms_inventory_skus || []).length} SKUs)</option>` +
        allCats.map((c) => `<option value="${esc(c)}">${esc(c)}</option>`).join("");
      wmsFilter.value = allCats.includes(prevWmsCat) ? prevWmsCat : "ALL";
      renderWmsTable();
    }

    function renderSubgroupDrilldown() {
      const d = state.detail;
      if (!d) return;
      const cat = document.getElementById("categoryDrillSelect").value;
      const rec = (d.recommendations || []).find((r) => r.sku_category === cat);
      const rows = (rec && rec.top_subgroups) ? rec.top_subgroups : [];
      document.getElementById("subgroupsTbody").innerHTML = rows.map((s) => `<tr>
        <td class="mono"><strong>${esc(s.sku_subgroup)}</strong></td>
        <td class="mono">${esc(s.sku_id)}</td>
        <td>${esc(s.sku_name)}</td>
        <td>${esc((s.variations || []).join(" · "))}</td>
        <td class="num">${Number(s.margin_pct).toFixed(1)}%</td>
        <td class="num">${s.available_qty}</td>
        <td>${statusTag(s.stock_status)}</td>
      </tr>`).join("") || `<tr><td colspan="7">All subgroups currently out of stock for this category.</td></tr>`;
    }

    function renderWmsTable() {
      const d = state.detail;
      if (!d) return;
      const filter = document.getElementById("wmsCategoryFilter").value;
      const skus = (d.wms_inventory_skus || []).filter((s) => filter === "ALL" || s.sku_category === filter);
      document.getElementById("wmsTbody").innerHTML = skus.map((s) => `<tr>
        <td class="mono">${esc(s.sku_id)}</td>
        <td class="mono">${esc(s.sku_category)}</td>
        <td class="mono">${esc(s.sku_subgroup)}</td>
        <td>${esc((s.variations || []).join(" · "))}</td>
        <td class="num">${s.available_qty}</td>
        <td class="num">${Number(s.days_of_cover).toFixed(1)}</td>
        <td class="num">${s.hours_to_expiry == null ? "—" : s.hours_to_expiry}</td>
        <td class="num">${Number(s.margin_pct).toFixed(1)}%</td>
        <td>${statusTag(s.stock_status)}</td>
      </tr>`).join("");
    }

    function renderSources() {
      document.getElementById("sourcesTbody").innerHTML = state.sources.map((s) => `<tr>
        <td><strong>${esc(s.name)}</strong></td>
        <td>${statusTag(s.active_mode)}</td>
        <td class="mono">${esc(s.availability)}</td>
        <td class="mono">${esc(s.kafka_topic)}</td>
        <td>${esc(s.free_tier)}</td>
      </tr>`).join("");
    }

    async function loadCity(cityId, preferredPin) {
      state.city = cityId;
      const [recData, sources] = await Promise.all([
        fetchJson(`/api/v1/assortment/recommendations?city_id=${encodeURIComponent(cityId)}`),
        fetchJson(`/api/v1/assortment/data-sources`),
      ]);
      state.metroItems = recData.items || [];
      state.sources = sources || [];
      renderSources();

      const pinSel = document.getElementById("pinSelect");
      pinSel.innerHTML = state.metroItems.map((it) =>
        `<option value="${esc(it.pin_code)}">${esc(it.pin_code)} — ${esc(it.zone_name)} (${esc(it.city_id)} · ${esc(it.recommended_primary_range)})</option>`
      ).join("");

      const targetPin = (preferredPin && state.metroItems.some((i) => i.pin_code === preferredPin))
        ? preferredPin
        : (state.metroItems[0] ? state.metroItems[0].pin_code : "400050");
      pinSel.value = targetPin;
      await loadPinDetail(targetPin);
    }

    async function loadPinDetail(pinCode) {
      state.detail = await fetchJson(`/api/v1/assortment/signals/${encodeURIComponent(pinCode)}`);
      renderDetail();
    }

    // Event bindings
    document.getElementById("cityFilter").addEventListener("change", (e) => loadCity(e.target.value));
    document.getElementById("pinSelect").addEventListener("change", (e) => loadPinDetail(e.target.value));
    document.getElementById("categoryDrillSelect").addEventListener("change", renderSubgroupDrilldown);
    document.getElementById("wmsCategoryFilter").addEventListener("change", renderWmsTable);

    ["simRain", "simTemp", "simAqi"].forEach((id) => {
      document.getElementById(id).addEventListener("input", (e) => {
        document.getElementById(id + "Val").textContent = id === "simAqi" ? e.target.value : Number(e.target.value).toFixed(1);
      });
    });

    document.getElementById("btnApplySim").addEventListener("click", async () => {
      const pin = document.getElementById("pinSelect").value;
      await fetchJson("/api/v1/preview/simulate", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          pin_code: pin,
          precip_mm: Number(document.getElementById("simRain").value),
          apparent_temp_c: Number(document.getElementById("simTemp").value),
          us_aqi: Number(document.getElementById("simAqi").value),
        }),
      });
      await loadCity(state.city, pin);
    });

    document.getElementById("btnSimulateOos").addEventListener("click", async () => {
      if (!state.detail) return;
      const pin = state.detail.pin_code;
      const topCat = state.detail.recommended_primary_range;
      await fetchJson("/api/v1/preview/simulate", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ pin_code: pin, force_oos_category: topCat }),
      });
      await loadCity(state.city, pin);
    });

    document.getElementById("btnResetSim").addEventListener("click", async () => {
      const pin = document.getElementById("pinSelect").value;
      await fetchJson("/api/v1/preview/simulate", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ pin_code: pin, reset: true }),
      });
      await loadCity(state.city, pin);
    });

    document.getElementById("btnExportPinCsv").addEventListener("click", () => {
      const d = state.detail;
      if (!d) return;
      const rows = (d.recommendations || []).map((r) => {
        const bd = r.factor_breakdown || {};
        const topSg = (r.top_subgroups || [{}])[0] || {};
        return {
          evaluated_at_utc: d.evaluated_at_utc,
          pin_code: d.pin_code,
          city_id: d.city_id,
          zone_name: d.zone_name,
          sku_category: r.sku_category,
          composite_score: r.composite_score,
          marketing_action: r.marketing_action,
          wms_gate_status: r.wms_gate_status,
          avg_margin_pct: r.avg_margin_pct,
          top_sku_subgroup: topSg.sku_subgroup || "",
          hero_variations: (topSg.variations || []).join(" | "),
          suggested_ad_headline: r.suggested_ad_headline,
          pts_weather_aqi: bd.weather_aqi || 0,
          pts_sports_schedule: bd.sports_schedule || 0,
          pts_road_traffic: bd.road_traffic || 0,
          pts_app_clickstream: bd.app_clickstream || 0,
          pts_pos_market_basket: bd.pos_market_basket || 0,
          pts_nearby_events_pois: bd.nearby_events_pois || 0,
          pts_wms_inventory_adj: bd.wms_inventory_adj || 0,
        };
      });
      downloadFile(`geosurge_assortment_${d.pin_code}.csv`, toCsv(rows), "text/csv;charset=utf-8");
    });

    document.getElementById("btnExportJson").addEventListener("click", () => {
      const d = state.detail;
      if (!d) return;
      const recs = d.recommendations || [];
      const payload = {
        schema_version: "geosurge.assortment_export.v1",
        evaluated_at_utc: d.evaluated_at_utc,
        pin_code: d.pin_code,
        city_id: d.city_id,
        zone_name: d.zone_name,
        recommended_primary_range: d.recommended_primary_range,
        recommended_primary_subgroup: d.recommended_primary_subgroup,
        recommended_marketing_action: d.recommended_marketing_action,
        suppressed_oos_categories: recs.filter((r) => r.wms_gate_status === "SUPPRESSED_OUT_OF_STOCK").map((r) => r.sku_category),
        actionable_campaigns: recs.filter((r) => ["AGGRESSIVE_BOOST", "TARGETED_CROSS_SELL"].includes(r.marketing_action)),
      };
      downloadFile(`geosurge_campaign_payload_${d.pin_code}.json`, JSON.stringify(payload, null, 2), "application/json");
    });

    document.getElementById("btnExportMetroCsv").addEventListener("click", () => {
      const rows = state.metroItems.map((it) => ({
        pin_code: it.pin_code,
        city_id: it.city_id,
        zone_name: it.zone_name,
        recommended_primary_range: it.recommended_primary_range,
        recommended_primary_subgroup: it.recommended_primary_subgroup,
        recommended_marketing_action: it.recommended_marketing_action,
        top_score: ((it.recommendations || [{}])[0] || {}).composite_score || 0,
        evaluated_at_utc: it.evaluated_at_utc,
      }));
      downloadFile(`geosurge_metro_assortment_${state.city.toLowerCase()}.csv`, toCsv(rows), "text/csv;charset=utf-8");
    });

    document.querySelectorAll(".tab-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        document.querySelectorAll(".tab-btn").forEach((b) => b.classList.remove("active"));
        document.querySelectorAll(".panel").forEach((p) => p.classList.remove("active"));
        btn.classList.add("active");
        document.getElementById("tab-" + btn.dataset.tab).classList.add("active");
      });
    });

    loadCity("ALL", "400050").catch((err) => {
      document.getElementById("kpiPrimaryRange").textContent = "Error loading signals";
      document.getElementById("kpiPrimarySubgroup").textContent = err.message;
    });
  </script>
</body>
</html>
"""


class GeoSurgePreviewHandler(BaseHTTPRequestHandler):
    """HTTP handler serving the GeoSurge live preview UI and assortment REST endpoints."""

    def log_message(self, format: str, *args: Any) -> None:
        sys.stdout.write(f"[geosurge-preview] {self.address_string()} - {format % args}\n")
        sys.stdout.flush()

    def _send_json(self, payload: Any, status: int = HTTPStatus.OK) -> None:
        raw = json.dumps(payload, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(raw)

    def _send_html(self, html: str, status: int = HTTPStatus.OK) -> None:
        raw = html.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(raw)

    def _read_json_body(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0") or 0)
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        return json.loads(raw.decode("utf-8"))

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        qs = parse_qs(parsed.query)

        try:
            if path in ("/", "/index.html"):
                self._send_html(INDEX_HTML)
                return

            if path == "/api/v1/system/health":
                self._send_json(
                    {
                        "status": "ok",
                        "mode": "preview_stdlib_engine",
                        "pincodes_loaded": len(load_pincodes()),
                        "categories": len(SKU_CATEGORIES),
                        "subgroups": len(SKU_SUBGROUPS),
                        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                    }
                )
                return

            if path == "/api/v1/assortment/data-sources":
                self._send_json(_data_sources_payload())
                return

            if path == "/api/v1/assortment/catalog":
                self._send_json(
                    {
                        "total_categories": len(SKU_CATEGORIES),
                        "total_subgroups": len(SKU_SUBGROUPS),
                        "items": [
                            {
                                "sku_id": s.sku_id,
                                "name": s.name,
                                "sku_category": s.sku_category,
                                "sku_subgroup": s.sku_subgroup,
                                "variations": list(s.variations),
                                "mrp_inr": s.mrp_inr,
                                "margin_pct": s.margin_pct,
                                "perishable": s.perishable,
                                "heat_sensitive": s.heat_sensitive,
                                "ad_hook": s.ad_hook,
                            }
                            for s in PRODUCT_CATALOG
                        ],
                    }
                )
                return

            if path == "/api/v1/assortment/recommendations":
                city_id = (qs.get("city_id", ["ALL"])[0] or "ALL").upper()
                pin_code = (qs.get("pin_code", [""])[0] or "").strip()
                if pin_code:
                    items = [_evaluate_pin(pin_code, include_skus=False)]
                else:
                    pins = [
                        p["pin_code"]
                        for p in load_pincodes()
                        if city_id == "ALL" or p["city_id"] == city_id
                    ]
                    items = [_evaluate_pin(pc, include_skus=False) for pc in pins]
                self._send_json({"city_id": city_id, "count": len(items), "items": items})
                return

            if path.startswith("/api/v1/assortment/signals/"):
                pin_code = path.rsplit("/", 1)[-1].strip()
                self._send_json(_evaluate_pin(pin_code, include_skus=True))
                return

            self._send_json({"detail": f"Not found: {path}"}, status=HTTPStatus.NOT_FOUND)
        except KeyError as exc:
            self._send_json({"detail": str(exc)}, status=HTTPStatus.NOT_FOUND)
        except Exception as exc:
            self._send_json({"detail": str(exc)}, status=HTTPStatus.INTERNAL_SERVER_ERROR)

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/")
        try:
            body = self._read_json_body()

            if path == "/api/v1/ingest/wms-inventory":
                pin_code = str(body.get("pin_code") or "").strip()
                if pin_code not in load_pincodes_by_code():
                    self._send_json({"detail": f"Unknown pin_code: {pin_code}"}, status=HTTPStatus.BAD_REQUEST)
                    return
                items = body.get("items") or []
                with _LOCK:
                    _WMS_OVERRIDES[pin_code] = (time.time() + _TTL_SECONDS, items)
                self._send_json({"status": "accepted", "pin_code": pin_code, "items_count": len(items)})
                return

            if path == "/api/v1/ingest/clickstream":
                pin_code = str(body.get("pin_code") or "").strip()
                if pin_code not in load_pincodes_by_code():
                    self._send_json({"detail": f"Unknown pin_code: {pin_code}"}, status=HTTPStatus.BAD_REQUEST)
                    return
                with _LOCK:
                    _CLICKSTREAM_OVERRIDES[pin_code] = (time.time() + _TTL_SECONDS, body)
                self._send_json({"status": "accepted", "pin_code": pin_code})
                return

            if path == "/api/v1/preview/simulate":
                pin_code = str(body.get("pin_code") or "").strip()
                if pin_code not in load_pincodes_by_code():
                    self._send_json({"detail": f"Unknown pin_code: {pin_code}"}, status=HTTPStatus.BAD_REQUEST)
                    return
                if body.get("reset"):
                    with _LOCK:
                        _WEATHER_OVERRIDES.pop(pin_code, None)
                        _WMS_OVERRIDES.pop(pin_code, None)
                        _CLICKSTREAM_OVERRIDES.pop(pin_code, None)
                    self._send_json({"status": "reset", "pin_code": pin_code})
                    return

                if any(k in body for k in ("precip_mm", "apparent_temp_c", "us_aqi")):
                    meta = load_pincodes_by_code()[pin_code]
                    cur = _get_weather_for_pin(pin_code, str(meta["city_id"]))
                    cur["precip_mm"] = float(body.get("precip_mm", cur["precip_mm"]))
                    cur["apparent_temp_c"] = float(body.get("apparent_temp_c", cur["apparent_temp_c"]))
                    cur["us_aqi"] = float(body.get("us_aqi", cur["us_aqi"]))
                    with _LOCK:
                        _WEATHER_OVERRIDES[pin_code] = cur

                oos_cat = body.get("force_oos_category")
                if oos_cat:
                    now_utc = datetime.now(timezone.utc)
                    meta = load_pincodes_by_code()[pin_code]
                    base_wms = _get_live_wms(pin_code) or generate_synthetic_wms_inventory(
                        pin_code, str(meta["city_id"]), now_utc
                    )
                    updated = []
                    for row in base_wms:
                        copy_row = dict(row)
                        if copy_row["sku_category"] == oos_cat:
                            copy_row["available_qty"] = 0
                            copy_row["days_of_cover"] = 0.0
                            copy_row["stock_status"] = "OUT_OF_STOCK"
                            copy_row["data_source"] = "live_override:preview_simulator"
                        updated.append(copy_row)
                    with _LOCK:
                        _WMS_OVERRIDES[pin_code] = (time.time() + _TTL_SECONDS, updated)

                self._send_json({"status": "updated", "pin_code": pin_code})
                return

            self._send_json({"detail": f"Not found: {path}"}, status=HTTPStatus.NOT_FOUND)
        except Exception as exc:
            self._send_json({"detail": str(exc)}, status=HTTPStatus.BAD_REQUEST)


def main() -> None:
    port = int(os.getenv("PORT", "3000"))
    server = ThreadingHTTPServer(("0.0.0.0", port), GeoSurgePreviewHandler)
    print(f"GeoSurge Preview Server listening on http://0.0.0.0:{port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
