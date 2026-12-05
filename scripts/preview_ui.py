"""Executive HTML/CSS/JS frontend template for GeoSurge Strategic Command Center."""

from __future__ import annotations

INDEX_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>GeoSurge — Strategic Ad Decision &amp; 30-Day Demand Planner</title>
  <meta name="description" content="Hyper-local quick-commerce ad decision engine, unit economics, 7-to-30 day demand roadmap, and 12-source signal fusion across Mumbai, Bengaluru, and Delhi NCR." />
  <link rel="preconnect" href="https://fonts.googleapis.com" />
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin />
  <link href="https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;600;700&family=JetBrains+Mono:wght@400;500;600&family=Plus+Jakarta+Sans:wght@600;700&display=swap" rel="stylesheet" />
  <style>
    :root {
      --bg: #f8f9fb;
      --surface: #ffffff;
      --surface-subtle: #f2f4f7;
      --border: #e3e7ee;
      --border-strong: #cdd4df;
      --ink: #0f172a;
      --ink-secondary: #334155;
      --ink-muted: #64748b;
      --accent: #0f4c81;
      --accent-hover: #0a365c;
      --accent-tint: #eef5fc;
      --ok: #15803d;
      --ok-tint: #f0fdf4;
      --warn: #b45309;
      --warn-tint: #fffbeb;
      --danger: #b91c1c;
      --danger-tint: #fef2f2;
      --c-weather: #2563eb;
      --c-sports: #d97706;
      --c-traffic: #dc2626;
      --c-click: #0d9488;
      --c-basket: #7c3aed;
      --c-nearby: #db2777;
      --c-wms: #16a34a;
      --ch-push: #0f4c81;
      --ch-meta: #2563eb;
      --ch-wa: #15803d;
      --ch-google: #d97706;
      --radius: 10px;
      --radius-sm: 6px;
      --font-display: "Plus Jakarta Sans", -apple-system, BlinkMacSystemFont, sans-serif;
      --font-body: "DM Sans", -apple-system, BlinkMacSystemFont, sans-serif;
      --font-mono: "JetBrains Mono", ui-monospace, SFMono-Regular, Menlo, monospace;
    }

    * { box-sizing: border-box; }
    html { scroll-behavior: smooth; }
    body {
      margin: 0;
      font-family: var(--font-body);
      font-size: 14px;
      line-height: 1.5;
      color: var(--ink);
      background: var(--bg);
      -webkit-font-smoothing: antialiased;
    }

    /* Top Bar — Strict 3-Zone Contract */
    .topbar {
      background: var(--surface);
      border-bottom: 1px solid var(--border);
      position: sticky;
      top: 0;
      z-index: 30;
    }
    .topbar-inner {
      max-width: 1360px;
      margin: 0 auto;
      padding: 14px 28px;
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 32px;
    }
    .brand-link {
      font-family: var(--font-display);
      font-size: 18px;
      font-weight: 700;
      letter-spacing: -0.025em;
      color: var(--ink);
      text-decoration: none;
      white-space: nowrap;
      flex-shrink: 0;
    }
    .topnav {
      display: flex;
      align-items: center;
      gap: 24px;
    }
    .topnav a {
      font-size: 13.5px;
      font-weight: 500;
      color: var(--ink-secondary);
      text-decoration: none;
      white-space: nowrap;
      flex-shrink: 0;
      padding-bottom: 2px;
      border-bottom: 2px solid transparent;
      transition: color 0.15s ease, border-color 0.15s ease;
    }
    .topnav a:hover {
      color: var(--ink);
      border-bottom-color: var(--accent);
    }

    /* Buttons & Form Controls */
    button, select {
      font-family: var(--font-body);
      font-size: 13px;
      border-radius: var(--radius-sm);
      border: 1px solid var(--border-strong);
      background: var(--surface);
      color: var(--ink);
      padding: 8px 14px;
      cursor: pointer;
      white-space: nowrap;
      flex-shrink: 0;
      transition: background 0.15s ease, border-color 0.15s ease, color 0.15s ease;
    }
    button:focus-visible, select:focus-visible, a:focus-visible {
      outline: 2px solid var(--accent);
      outline-offset: 2px;
    }
    .btn-primary {
      background: var(--accent);
      border-color: var(--accent);
      color: #ffffff;
      font-weight: 600;
      padding: 8px 16px;
    }
    .btn-primary:hover { background: var(--accent-hover); border-color: var(--accent-hover); }
    .btn-secondary {
      background: var(--surface);
      border-color: var(--border-strong);
      color: var(--ink-secondary);
      font-weight: 500;
    }
    .btn-secondary:hover { background: var(--surface-subtle); color: var(--ink); }

    /* Main Workspace Container */
    .workspace {
      max-width: 1360px;
      margin: 0 auto;
      padding: 24px 28px 64px;
      display: flex;
      flex-direction: column;
      gap: 28px;
    }

    /* Context Selector Bar */
    .context-bar {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 16px;
      padding-bottom: 18px;
      border-bottom: 1px solid var(--border);
    }
    .context-selectors {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 10px;
    }
    .context-meta {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 8px;
      font-size: 13px;
      color: var(--ink-muted);
    }
    .context-meta strong { color: var(--ink-secondary); font-weight: 600; }
    .context-actions {
      display: flex;
      align-items: center;
      gap: 8px;
    }

    /* Single-Elevation Surface */
    .surface {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 24px 28px;
      scroll-margin-top: 76px;
    }
    #signals { scroll-margin-top: 84px; }
    .section-head {
      display: flex;
      flex-wrap: wrap;
      align-items: baseline;
      justify-content: space-between;
      gap: 12px;
      margin-bottom: 18px;
    }
    .section-title {
      margin: 0;
      font-family: var(--font-display);
      font-size: 19px;
      font-weight: 700;
      letter-spacing: -0.02em;
      color: var(--ink);
      text-wrap: balance;
    }
    .section-sub {
      margin: 4px 0 0;
      font-size: 13.5px;
      color: var(--ink-muted);
    }

    /* Focal Anchor: Launch-Ready Ad Decision Brief */
    .brief-header {
      display: flex;
      flex-wrap: wrap;
      align-items: flex-start;
      justify-content: space-between;
      gap: 20px;
      padding-bottom: 20px;
      border-bottom: 1px solid var(--border);
    }
    .brief-kicker {
      font-size: 13px;
      font-weight: 600;
      color: var(--ink-muted);
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 8px;
      margin-bottom: 6px;
    }
    .verdict-text { font-weight: 700; }
    .verdict-ok { color: var(--ok); }
    .verdict-warn { color: var(--warn); }
    .verdict-danger { color: var(--danger); }
    .brief-title {
      margin: 0 0 8px;
      font-family: var(--font-display);
      font-size: 26px;
      font-weight: 700;
      letter-spacing: -0.025em;
      line-height: 1.2;
      color: var(--ink);
      text-wrap: balance;
    }
    .brief-why {
      margin: 0;
      font-size: 14.5px;
      color: var(--ink-secondary);
      max-width: 78ch;
    }
    .offer-summary {
      min-width: 300px;
      max-width: 420px;
      background: var(--surface-subtle);
      border-radius: var(--radius-sm);
      padding: 14px 16px;
    }
    .offer-label {
      font-size: 12px;
      font-weight: 600;
      color: var(--ink-muted);
      margin-bottom: 4px;
    }
    .offer-name {
      font-family: var(--font-display);
      font-size: 15px;
      font-weight: 700;
      color: var(--ink);
      margin-bottom: 6px;
    }
    .offer-pricing {
      font-family: var(--font-mono);
      font-size: 13.5px;
      font-weight: 600;
      color: var(--accent);
      font-variant-numeric: tabular-nums;
      margin-bottom: 6px;
    }
    .offer-copy {
      font-size: 12.5px;
      color: var(--ink-secondary);
      font-style: italic;
    }

    /* 4-Column Proof Metric Strip */
    .metric-strip {
      display: grid;
      grid-template-columns: repeat(4, minmax(0, 1fr));
      gap: 20px;
      padding: 20px 0;
      border-bottom: 1px solid var(--border);
    }
    .metric-cell {
      display: flex;
      flex-direction: column;
      gap: 3px;
    }
    .metric-label {
      font-size: 12.5px;
      font-weight: 500;
      color: var(--ink-muted);
    }
    .metric-val {
      font-family: var(--font-mono);
      font-size: 22px;
      font-weight: 600;
      letter-spacing: -0.02em;
      color: var(--ink);
      font-variant-numeric: tabular-nums;
    }
    .metric-note {
      font-size: 12.5px;
      color: var(--ink-muted);
    }

    /* 2-Column Execution Split */
    .split-2 {
      display: grid;
      grid-template-columns: 1.15fr 1fr;
      gap: 32px;
      padding-top: 20px;
    }
    .subhead {
      margin: 0 0 10px;
      font-family: var(--font-display);
      font-size: 14.5px;
      font-weight: 700;
      color: var(--ink);
    }
    .channel-bar {
      height: 10px;
      border-radius: 5px;
      background: var(--surface-subtle);
      display: flex;
      overflow: hidden;
      margin-bottom: 14px;
    }
    .channel-seg { height: 100%; }

    .decision-list {
      list-style: none;
      margin: 0;
      padding: 0;
      display: flex;
      flex-direction: column;
      gap: 10px;
    }
    .decision-list li {
      padding-bottom: 10px;
      border-bottom: 1px solid var(--border);
      font-size: 13px;
      color: var(--ink-secondary);
    }
    .decision-list li:last-child { border-bottom: none; padding-bottom: 0; }
    .decision-list strong { color: var(--ink); }

    /* Segmented Controls & Tabs */
    .segmented {
      display: inline-flex;
      flex-wrap: wrap;
      gap: 4px;
      padding: 4px;
      background: var(--surface-subtle);
      border-radius: 8px;
    }
    .seg-btn {
      border: none;
      background: transparent;
      color: var(--ink-secondary);
      font-weight: 600;
      font-size: 13px;
      padding: 7px 14px;
      border-radius: 6px;
    }
    .seg-btn:hover { color: var(--ink); }
    .seg-btn.active {
      background: var(--surface);
      color: var(--accent);
      box-shadow: 0 1px 2px rgba(15, 23, 42, 0.08);
    }

    .tabs-bar {
      display: flex;
      flex-wrap: wrap;
      gap: 6px;
      border-bottom: 1px solid var(--border);
      margin-bottom: 18px;
    }
    .tab-btn {
      border: none;
      border-bottom: 2px solid transparent;
      border-radius: 0;
      background: transparent;
      color: var(--ink-muted);
      font-weight: 600;
      font-size: 13.5px;
      padding: 10px 14px;
    }
    .tab-btn:hover { color: var(--ink); }
    .tab-btn.active {
      color: var(--accent);
      border-bottom-color: var(--accent);
    }
    .panel { display: none; }
    .panel.active { display: block; }

    /* Horizon Summary Strip */
    .horizon-banner {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 16px;
      padding: 14px 16px;
      background: var(--surface-subtle);
      border-radius: var(--radius-sm);
      margin-bottom: 16px;
    }
    .horizon-banner p {
      margin: 0;
      font-size: 13.5px;
      color: var(--ink-secondary);
      max-width: 72ch;
    }
    .horizon-kpis {
      display: flex;
      flex-wrap: wrap;
      gap: 20px;
      font-family: var(--font-mono);
      font-size: 13px;
      color: var(--ink);
      font-variant-numeric: tabular-nums;
    }

    /* Compact Enterprise Data Tables */
    .table-wrap {
      overflow-x: auto;
      border: 1px solid var(--border);
      border-radius: var(--radius-sm);
    }
    table {
      width: 100%;
      border-collapse: collapse;
      font-size: 13px;
      background: var(--surface);
    }
    th, td {
      padding: 10px 12px;
      text-align: left;
      border-bottom: 1px solid var(--border);
      vertical-align: top;
    }
    th {
      background: var(--surface-subtle);
      font-size: 12px;
      font-weight: 600;
      color: var(--ink-secondary);
      white-space: nowrap;
    }
    tbody tr:hover { background: #fafbfd; }
    tr:last-child td { border-bottom: none; }
    .mono { font-family: var(--font-mono); font-size: 12px; }
    .num {
      text-align: right;
      font-family: var(--font-mono);
      font-size: 12.5px;
      font-variant-numeric: tabular-nums;
      white-space: nowrap;
    }

    /* Clean Unboxed Semantic Status Text (Zero-Pill Discipline) */
    .st {
      font-family: var(--font-mono);
      font-size: 12px;
      font-weight: 600;
      white-space: nowrap;
    }
    .st-ok { color: var(--ok); }
    .st-warn { color: var(--warn); }
    .st-danger { color: var(--danger); }
    .st-info { color: var(--accent); }
    .st-muted { color: var(--ink-muted); }

    /* Attribution Stacked Bar Chart & Sandbox */
    .sandbox-bar {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 16px;
      padding: 14px 16px;
      background: var(--surface-subtle);
      border-radius: var(--radius-sm);
      margin-bottom: 18px;
    }
    .sim-group {
      display: flex;
      align-items: center;
      gap: 8px;
      font-size: 13px;
      color: var(--ink-secondary);
    }
    .sim-group strong {
      font-family: var(--font-mono);
      font-size: 12.5px;
      color: var(--ink);
      min-width: 40px;
      font-variant-numeric: tabular-nums;
    }
    input[type="range"] { width: 96px; accent-color: var(--accent); }

    .legend {
      display: flex;
      flex-wrap: wrap;
      gap: 14px;
      font-size: 12.5px;
      color: var(--ink-muted);
      margin-bottom: 12px;
    }
    .legend-item { display: inline-flex; align-items: center; gap: 6px; }
    .swatch { width: 10px; height: 10px; border-radius: 2px; display: inline-block; }

    .bar-chart { display: flex; flex-direction: column; gap: 7px; margin-bottom: 20px; }
    .bar-row {
      display: grid;
      grid-template-columns: 220px 1fr 56px;
      align-items: center;
      gap: 12px;
      font-size: 12.5px;
    }
    .bar-label {
      font-family: var(--font-mono);
      font-size: 11.5px;
      color: var(--ink-secondary);
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }
    .bar-track {
      height: 14px;
      background: var(--surface-subtle);
      border-radius: 3px;
      display: flex;
      overflow: hidden;
    }
    .bar-seg { height: 100%; }
    .bar-score {
      text-align: right;
      font-family: var(--font-mono);
      font-weight: 600;
      font-variant-numeric: tabular-nums;
    }

    .grid-2 { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 24px; }
    .grid-3 { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 20px; }

    .subtabs {
      display: flex;
      flex-wrap: wrap;
      gap: 6px;
      margin: 16px 0 14px;
    }
    .subtab-btn {
      padding: 6px 12px;
      font-size: 12.5px;
      font-weight: 600;
      border: 1px solid var(--border);
      background: var(--surface);
      color: var(--ink-secondary);
    }
    .subtab-btn.active {
      background: var(--accent-tint);
      border-color: #b7d3ee;
      color: var(--accent);
    }
    .subpanel { display: none; }
    .subpanel.active { display: block; }

    .error-banner {
      display: none;
      padding: 12px 16px;
      border: 1px solid #fecaca;
      background: var(--danger-tint);
      color: var(--danger);
      border-radius: var(--radius-sm);
      font-size: 13.5px;
    }
    .error-banner.visible { display: block; }

    @media (max-width: 1024px) {
      .metric-strip { grid-template-columns: repeat(2, minmax(0, 1fr)); }
      .split-2, .grid-2, .grid-3 { grid-template-columns: 1fr; }
      .topnav { display: none; }
    }
    @media (max-width: 640px) {
      .topbar-inner { padding: 12px 16px; }
      .workspace { padding: 16px 16px 48px; }
      .surface { padding: 18px 16px; }
      .metric-strip { grid-template-columns: 1fr; }
      .bar-row { grid-template-columns: 140px 1fr 48px; }
      .offer-summary { min-width: 0; width: 100%; }
    }
  </style>
</head>
<body>
  <header class="topbar">
    <div class="topbar-inner">
      <a href="#brief" class="brand-link">GeoSurge</a>
      <nav class="topnav" aria-label="Primary Navigation">
        <a href="#brief">Ad Brief</a>
        <a href="#roadmap">7–30d Roadmap</a>
        <a href="#workspace">Economics &amp; Supply</a>
        <a href="#signals">7-Factor Signals</a>
      </nav>
      <button id="btnExportBrief" class="btn-primary" type="button">Export Campaign Brief</button>
    </div>
  </header>

  <main class="workspace">
    <div id="errorBanner" class="error-banner" role="alert"></div>

    <section class="context-bar" aria-label="Location and Export Controls">
      <div class="context-selectors">
        <select id="cityFilter" aria-label="Metro Filter">
          <option value="ALL">All Metros (30 Pins)</option>
          <option value="BOM">Mumbai (BOM)</option>
          <option value="BLR">Bengaluru (BLR)</option>
          <option value="DEL">Delhi NCR (DEL)</option>
        </select>
        <select id="pinSelect" aria-label="Pin Code Selector"></select>
      </div>
      <div class="context-meta" id="pinContextMeta">Loading hyper-local context…</div>
      <div class="context-actions">
        <button id="btnExportPinCsv" class="btn-secondary" type="button">Export Pin CSV</button>
        <button id="btnExportMetroCsv" class="btn-secondary" type="button">Export Metro CSV</button>
      </div>
    </section>

    <!-- 1. Focal Anchor: Launch-Ready Ad Decision Brief -->
    <section id="brief" class="surface" aria-label="Launch-Ready Ad Decision Brief">
      <div class="brief-header">
        <div>
          <div class="brief-kicker">
            <span>Recommended Ad Decision</span>
            <span aria-hidden="true">·</span>
            <span id="briefVerdict" class="verdict-text verdict-ok">—</span>
            <span aria-hidden="true">·</span>
            <span id="briefFlight">—</span>
          </div>
          <h1 class="brief-title" id="briefCampaignName">Loading campaign brief…</h1>
          <p class="brief-why" id="briefWhyNow">—</p>
        </div>
        <div class="offer-summary">
          <div class="offer-label">Hero Offer &amp; Bundled Creative</div>
          <div class="offer-name" id="briefOfferTitle">—</div>
          <div class="offer-pricing" id="briefOfferPricing">—</div>
          <div class="offer-copy" id="briefHeadline">—</div>
        </div>
      </div>

      <div class="metric-strip">
        <div class="metric-cell">
          <span class="metric-label">Daily Campaign Budget</span>
          <span class="metric-val" id="kpiBudget">—</span>
          <span class="metric-note" id="kpiBudgetNote">—</span>
        </div>
        <div class="metric-cell">
          <span class="metric-label">Expected Net Profit</span>
          <span class="metric-val" id="kpiNetProfit">—</span>
          <span class="metric-note" id="kpiOrdersNote">—</span>
        </div>
        <div class="metric-cell">
          <span class="metric-label">Projected iROAS &amp; Net Margin</span>
          <span class="metric-val" id="kpiIroas">—</span>
          <span class="metric-note" id="kpiUnitContrib">—</span>
        </div>
        <div class="metric-cell">
          <span class="metric-label">Target Audience &amp; Fatigue Guard</span>
          <span class="metric-val" id="kpiReach">—</span>
          <span class="metric-note" id="kpiAudienceNote">—</span>
        </div>
      </div>

      <div class="split-2">
        <div>
          <h2 class="subhead">Channel Mix &amp; Budget Allocation</h2>
          <div class="channel-bar" id="channelBar" aria-label="Channel budget proportions"></div>
          <div class="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Channel</th>
                  <th class="num">Share</th>
                  <th class="num">Daily Spend</th>
                  <th>Execution Tactic</th>
                </tr>
              </thead>
              <tbody id="channelMixTbody"></tbody>
            </table>
          </div>
        </div>

        <div>
          <h2 class="subhead">Zero-Sum Funding, Runner-Up &amp; Blocked Spend</h2>
          <ul class="decision-list" id="decisionGuardrailsList"></ul>
        </div>
      </div>
    </section>

    <!-- 2. Three-Horizon Strategic Roadmap (Now / 1 Week / 1 Month) -->
    <section id="roadmap" class="surface" aria-label="Three-Horizon Strategic Roadmap">
      <div class="section-head">
        <div>
          <h2 class="section-title">Strategic Forecast &amp; Campaign Roadmap</h2>
          <p class="section-sub">Plan ad budgets, creative swaps, and vendor purchase orders from today out to 30 days ahead.</p>
        </div>
        <div class="segmented" role="tablist" aria-label="Planning Horizon">
          <button class="seg-btn active" data-horizon="now_48h" role="tab" aria-selected="true" type="button">Now · 0–48h</button>
          <button class="seg-btn" data-horizon="week_1" role="tab" aria-selected="false" type="button">1 Week Ahead · T+3–7d</button>
          <button class="seg-btn" data-horizon="month_1" role="tab" aria-selected="false" type="button">1 Month Ahead · T+8–30d</button>
        </div>
      </div>

      <div id="horizonContent"></div>
    </section>

    <!-- 3. Strategic Data & Signal Workspace -->
    <section id="workspace" class="surface" aria-label="Strategic Data and Telemetry">
      <div class="tabs-bar" role="tablist" aria-label="Strategic Data Views">
        <button class="tab-btn active" data-tab="economics" role="tab" aria-selected="true" type="button">Ad Economics &amp; Fatigue</button>
        <button class="tab-btn" data-tab="supply" role="tab" aria-selected="false" type="button">7–30d Supply &amp; POs</button>
        <button class="tab-btn" data-tab="audience" role="tab" aria-selected="false" type="button">Audience &amp; Competitors</button>
        <button class="tab-btn" data-tab="signals" id="signalsTabBtn" role="tab" aria-selected="false" type="button">7-Factor Signals &amp; Sandbox</button>
        <button class="tab-btn" data-tab="sources" role="tab" aria-selected="false" type="button">12 Data Sources</button>
      </div>

      <!-- Tab 1: Unit Economics & Creative Fatigue -->
      <div id="tab-economics" class="panel active">
        <div class="section-head">
          <div>
            <h3 class="subhead" style="margin-bottom:2px;">True Unit Economics &amp; Trailing 7-Day Ad Fatigue (All 13 Categories)</h3>
            <p class="section-sub" style="margin:0;">Net contribution accounts for gross margin minus promo discount, traffic-adjusted rider payout, and blended CAC.</p>
          </div>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Category</th>
                <th class="num">Score</th>
                <th class="num">AOV</th>
                <th class="num">Margin</th>
                <th class="num">Discount</th>
                <th class="num">Rider</th>
                <th class="num">CAC</th>
                <th class="num">Net / Order</th>
                <th class="num">iROAS</th>
                <th class="num">CTR / CVR</th>
                <th class="num">7d Freq</th>
                <th>Creative Status</th>
              </tr>
            </thead>
            <tbody id="economicsTbody"></tbody>
          </table>
        </div>
      </div>

      <!-- Tab 2: 7-30d Supply Chain Lead-Time & PO Readiness -->
      <div id="tab-supply" class="panel">
        <div class="section-head">
          <div>
            <h3 class="subhead" style="margin-bottom:2px;">Dark-Store Stock, Supplier Lead Times &amp; 30-Day Replenishment Plan</h3>
            <p class="section-sub" style="margin:0;">Compares current on-hand and in-transit POs against projected 7-day and 30-day event-adjusted burn rates.</p>
          </div>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Category</th>
                <th>Readiness</th>
                <th class="num">On Hand</th>
                <th class="num">In-Transit</th>
                <th class="num">Lead (d)</th>
                <th class="num">7d Demand</th>
                <th class="num">30d Demand</th>
                <th class="num">Stockout (d)</th>
                <th class="num">Rec. PO Qty</th>
                <th>Order By (IST)</th>
              </tr>
            </thead>
            <tbody id="supplyTbody"></tbody>
          </table>
        </div>
      </div>

      <!-- Tab 3: Audience / CRM Fatigue & Competitive Pressure -->
      <div id="tab-audience" class="panel">
        <div class="horizon-banner" id="audienceSummaryBanner"></div>
        <div class="grid-2">
          <div>
            <h3 class="subhead">Local Pin Audience Cohorts &amp; Push Eligibility</h3>
            <div class="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>Cohort Segment</th>
                    <th class="num">Users</th>
                    <th class="num">Push Opt-In</th>
                    <th class="num">Avg AOV</th>
                    <th>Best Channel</th>
                  </tr>
                </thead>
                <tbody id="cohortsTbody"></tbody>
              </table>
            </div>
          </div>
          <div>
            <h3 class="subhead">Quick-Commerce Competitor Promo Pulse</h3>
            <div class="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>Competitor</th>
                    <th>Promo Intensity</th>
                    <th class="num">Avg Discount</th>
                    <th class="num">ETA (min)</th>
                    <th>Focus Category</th>
                  </tr>
                </thead>
                <tbody id="competitorsTbody"></tbody>
              </table>
            </div>
          </div>
        </div>
      </div>

      <!-- Tab 4: 7-Factor Attribution & Live Sandbox -->
      <div id="tab-signals" class="panel">
        <div id="signals" class="sandbox-bar" aria-label="Live Signal Sandbox">
          <strong style="font-size:13px;color:var(--ink);">Live Signal Sandbox</strong>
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
          <button id="btnApplySim" class="btn-primary" type="button">Apply Override</button>
          <button id="btnSimulateOos" class="btn-secondary" type="button">Simulate Top-Range OOS</button>
          <button id="btnResetSim" class="btn-secondary" type="button">Reset Pin</button>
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

        <div class="subtabs" role="tablist" aria-label="Signal Drilldown">
          <button class="subtab-btn active" data-subtab="subgroups" type="button">13×39 Subgroups</button>
          <button class="subtab-btn" data-subtab="baskets" type="button">POS Basket Bundles</button>
          <button class="subtab-btn" data-subtab="clickstream" type="button">Search &amp; Clickstream</button>
          <button class="subtab-btn" data-subtab="external" type="button">Sports, Traffic &amp; POIs</button>
        </div>

        <div id="subtab-subgroups" class="subpanel active">
          <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:10px;gap:12px;">
            <span style="font-size:13px;color:var(--ink-muted);">Driver-aligned hero subcategories and SKU variations</span>
            <select id="categoryDrillSelect" aria-label="Inspect Category"></select>
          </div>
          <div class="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Subcategory</th>
                  <th>SKU ID</th>
                  <th>Product Range</th>
                  <th>Variations</th>
                  <th class="num">Margin</th>
                  <th class="num">Avail Qty</th>
                  <th>Status</th>
                </tr>
              </thead>
              <tbody id="subgroupsTbody"></tbody>
            </table>
          </div>
        </div>

        <div id="subtab-baskets" class="subpanel">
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

        <div id="subtab-clickstream" class="subpanel">
          <div class="grid-2">
            <div>
              <h4 class="subhead">Trending Local Searches (15m)</h4>
              <div class="table-wrap">
                <table>
                  <thead>
                    <tr><th>Query</th><th>Category</th><th class="num">Searches</th><th class="num">Lift</th><th class="num">ATC</th></tr>
                  </thead>
                  <tbody id="trendingTbody"></tbody>
                </table>
              </div>
            </div>
            <div>
              <h4 class="subhead">Zero-Result Unmet Demand</h4>
              <div class="table-wrap">
                <table>
                  <thead>
                    <tr><th>Query</th><th>Category</th><th class="num">Misses</th><th>Opportunity</th></tr>
                  </thead>
                  <tbody id="zeroResultTbody"></tbody>
                </table>
              </div>
            </div>
          </div>
        </div>

        <div id="subtab-external" class="subpanel">
          <div class="grid-3">
            <div>
              <h4 class="subhead">Sports Schedule</h4>
              <div class="table-wrap">
                <table>
                  <thead><tr><th>Match</th><th>Phase</th><th class="num">Impact</th></tr></thead>
                  <tbody id="sportsTbody"></tbody>
                </table>
              </div>
            </div>
            <div>
              <h4 class="subhead">Road Traffic Telemetry</h4>
              <div class="table-wrap">
                <table>
                  <thead><tr><th>Metric</th><th class="num">Value</th></tr></thead>
                  <tbody id="trafficTbody"></tbody>
                </table>
              </div>
            </div>
            <div>
              <h4 class="subhead">Nearby Venues &amp; POIs</h4>
              <div class="table-wrap">
                <table>
                  <thead><tr><th>Venue / POI</th><th>Type</th><th class="num">km</th><th class="num">Crowd</th></tr></thead>
                  <tbody id="poisTbody"></tbody>
                </table>
              </div>
            </div>
          </div>
        </div>
      </div>

      <!-- Tab 5: Complete 12-Source Data Collection Registry -->
      <div id="tab-sources" class="panel">
        <div class="section-head">
          <div>
            <h3 class="subhead" style="margin-bottom:2px;">Complete 12-Source Data Collection Matrix (7 Real-Time + 5 Strategic Planning Feeds)</h3>
            <p class="section-sub" style="margin:0;">Shows live API connectivity vs. deterministic local fallback and webhook ingest channels.</p>
          </div>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Data Stream</th>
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
      horizon: "now_48h",
      metroItems: [],
      detail: null,
      sources: [],
    };

    const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (m) => ({
      "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"
    }[m]));

    const inr = (v) => "₹" + Math.round(Number(v || 0)).toLocaleString("en-IN");
    const ACRONYMS = { Rte: "RTE", Otc: "OTC", Pos: "POS", Wms: "WMS", Po: "PO", Oos: "OOS", Aqi: "AQI", Api: "API", Crm: "CRM", Erp: "ERP", Ist: "IST" };
    const human = (s) => String(s || "—")
      .replace(/_/g, " ")
      .toLowerCase()
      .replace(/\b\w/g, (c) => c.toUpperCase())
      .replace(/\b(Rte|Otc|Pos|Wms|Po|Oos|Aqi|Api|Crm|Erp|Ist)\b/g, (m) => ACRONYMS[m] || m);

    const statusText = (val) => {
      const s = String(val || "—");
      let cls = "st-muted";
      if (["READY", "FRESH", "HEALTHY", "HEALTHY_STOCK", "HEALTHY_HEADROOM", "LAUNCH_NOW", "LIVE", "AGGRESSIVE_BOOST", "BOOST_OVERSTOCK_NEAR_EXPIRY"].includes(s) || s.startsWith("LIVE")) cls = "st-ok";
      else if (["PRE_STOCK_SOON", "MONITOR", "MODERATE", "CAP_NEAR", "LOW_STOCK", "THROTTLED_LOW_STOCK", "SWAP_CREATIVE_THEN_LAUNCH", "TARGETED_CROSS_SELL", "PRE_MATCH_STOCKUP"].includes(s)) cls = "st-warn";
      else if (["STOCKOUT_BLOCKED", "URGENT_PO_REQUIRED", "FATIGUED", "HIGH", "OUT_OF_STOCK", "SUPPRESSED_OUT_OF_STOCK", "SUPPRESS_AD_OOS", "HOLD_CONTROL_COHORT", "RESTOCK_FIRST", "HOLD_MARGIN_NEGATIVE"].includes(s)) cls = "st-danger";
      return `<span class="st ${cls}">${esc(human(s))}</span>`;
    };

    function showError(msg) {
      const el = document.getElementById("errorBanner");
      if (!msg) { el.classList.remove("visible"); el.textContent = ""; return; }
      el.textContent = msg;
      el.classList.add("visible");
    }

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

    function renderHorizon() {
      const plan = state.detail && state.detail.strategic_plan;
      if (!plan) return;
      const h = plan.horizons || {};
      const box = document.getElementById("horizonContent");

      if (state.horizon === "now_48h") {
        const nowH = h.now_48h || {};
        box.innerHTML = `
          <div class="horizon-banner">
            <p>${esc(nowH.objective)}</p>
            <div class="horizon-kpis">
              <span>Live Budget: <strong>${inr(nowH.budget_inr)}</strong></span>
              <span>Est. Net Profit: <strong>${inr(nowH.expected_net_profit_inr)}</strong></span>
            </div>
          </div>
          <div class="table-wrap">
            <table>
              <thead>
                <tr><th>Immediate Tactical Action (0–48h)</th><th>Status</th></tr>
              </thead>
              <tbody>
                ${(nowH.immediate_actions || []).map((act, idx) => `
                  <tr>
                    <td>${esc(act)}</td>
                    <td>${idx === 0 ? statusText(plan.ad_brief.verdict) : '<span class="st st-info">Active Guardrail</span>'}</td>
                  </tr>
                `).join("")}
              </tbody>
            </table>
          </div>`;
        return;
      }

      const target = state.horizon === "week_1" ? (h.week_1 || {}) : (h.month_1 || {});
      const items = target.items || [];
      box.innerHTML = `
        <div class="horizon-banner">
          <p>${esc(target.objective)}</p>
          <div class="horizon-kpis">
            <span>Catalysts: <strong>${target.catalyst_count || 0}</strong></span>
            <span>Reserved Media Budget: <strong>${inr(target.reserved_budget_inr)}</strong></span>
            <span>Categories Needing PO: <strong>${state.horizon === "week_1" ? (target.urgent_po_categories || 0) : (target.prestock_categories || 0)}</strong></span>
          </div>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Upcoming Demand Catalyst</th>
                <th>Date (IST)</th>
                <th class="num">Lead Window</th>
                <th>Primary Categories</th>
                <th class="num">Reserved Budget</th>
                <th>Supply &amp; PO Readiness</th>
                <th>Required Preparation</th>
              </tr>
            </thead>
            <tbody>
              ${items.length ? items.map((it) => `
                <tr>
                  <td><strong>${esc(it.title)}</strong><div style="font-size:12px;color:var(--ink-muted)">${esc(human(it.catalyst_type))}</div></td>
                  <td class="mono">${esc(it.start_date_ist)}</td>
                  <td class="num">T+${it.days_away}d</td>
                  <td>${(it.target_categories || []).slice(0, 2).map(human).join(", ")}</td>
                  <td class="num">${inr(it.reserved_budget_inr)}</td>
                  <td>${statusText(it.supply_readiness)}${it.recommended_po_qty > 0 ? `<div class="mono" style="color:var(--ink-muted)">PO +${it.recommended_po_qty} by ${esc(it.order_by_date_ist)}</div>` : ""}</td>
                  <td>${esc(it.prep_action)}</td>
                </tr>
              `).join("") : `<tr><td colspan="7">No forward catalysts scheduled in this window.</td></tr>`}
            </tbody>
          </table>
        </div>`;
    }

    function renderDetail() {
      const d = state.detail;
      if (!d || !d.strategic_plan) return;
      const plan = d.strategic_plan;
      const brief = plan.ad_brief;
      const sig = d.signals || {};
      const w = sig.weather_aqi || {};
      const tr = sig.road_traffic || {};
      const recs = d.recommendations || [];

      // Context meta (quiet unboxed text)
      document.getElementById("pinContextMeta").innerHTML = `
        <strong>${esc(d.zone_name)} (${esc(d.pin_code)})</strong>
        <span aria-hidden="true">·</span>
        <span>${esc(d.city_id)}</span>
        <span aria-hidden="true">·</span>
        <span>${d.cohort === "CONTROL" ? '<strong style="color:var(--danger)">Control Holdout</strong>' : 'Treatment Cohort'}</span>
        <span aria-hidden="true">·</span>
        <span>${w.precip_mm ?? 0} mm rain, ${w.apparent_temp_c ?? 28}°C, AQI ${w.us_aqi ?? 75}</span>
      `;

      // Launch-Ready Ad Decision Brief
      const verdictEl = document.getElementById("briefVerdict");
      verdictEl.textContent = brief.verdict_label;
      verdictEl.className = "verdict-text " + (
        brief.verdict === "LAUNCH_NOW" ? "verdict-ok"
        : brief.verdict === "SWAP_CREATIVE_THEN_LAUNCH" ? "verdict-warn"
        : "verdict-danger"
      );
      document.getElementById("briefFlight").textContent = `${brief.flight_window_hours}h Flight Window · Score ${Number(brief.composite_score).toFixed(1)}/100`;
      document.getElementById("briefCampaignName").textContent = brief.campaign_name;
      document.getElementById("briefWhyNow").textContent = brief.why_now;

      const offer = brief.bundle_offer || {};
      document.getElementById("briefOfferTitle").textContent = offer.title || "—";
      document.getElementById("briefOfferPricing").textContent =
        `${inr(offer.offer_price_inr)} (MRP ${inr(offer.mrp_inr)} · Save ${inr(offer.savings_inr)})`;
      document.getElementById("briefHeadline").textContent = `“${brief.headline || ""}”`;

      // 4 Financial & Audience KPIs
      document.getElementById("kpiBudget").textContent = inr(brief.daily_budget_inr);
      document.getElementById("kpiBudgetNote").textContent =
        brief.cohort === "CONTROL"
          ? `Shadow model suggests ${inr(brief.shadow_recommended_budget_inr)} (suppressed for geo-holdout)`
          : `Zero-sum funded across 4 channels`;

      document.getElementById("kpiNetProfit").textContent = inr(brief.expected_net_profit_inr);
      document.getElementById("kpiOrdersNote").textContent =
        brief.cohort === "CONTROL"
          ? "0 paid orders — organic holdout baseline"
          : `${brief.projected_incremental_orders} projected incremental orders`;

      document.getElementById("kpiIroas").textContent = `${Number(brief.projected_iroas).toFixed(2)}x`;
      document.getElementById("kpiUnitContrib").textContent = `Net contribution ${inr(brief.net_contribution_per_order_inr)} / order after rider & CAC`;

      document.getElementById("kpiReach").textContent = `${Number(brief.eligible_push_reach || 0).toLocaleString("en-IN")} users`;
      document.getElementById("kpiAudienceNote").textContent = `${brief.target_audience} · Creative: ${human(brief.creative_fatigue_status)}`;

      // Channel Mix bar & table
      const chColors = ["var(--ch-push)", "var(--ch-meta)", "var(--ch-wa)", "var(--ch-google)"];
      const channels = brief.channel_mix || [];
      document.getElementById("channelBar").innerHTML = channels.map((c, i) =>
        `<div class="channel-seg" style="width:${c.share_pct}%;background:${chColors[i % chColors.length]}" title="${esc(c.channel)}: ${c.share_pct}%"></div>`
      ).join("");
      document.getElementById("channelMixTbody").innerHTML = channels.map((c) => `
        <tr>
          <td><strong>${esc(c.channel)}</strong></td>
          <td class="num">${Number(c.share_pct).toFixed(1)}%</td>
          <td class="num"><strong>${inr(c.budget_inr)}</strong></td>
          <td>${esc(c.tactic)}</td>
        </tr>
      `).join("");

      // Zero-Sum Funding, Runner-Up & Suppressed Guardrails
      const guardrails = [];
      (brief.zero_sum_reallocation || []).forEach((src) => {
        guardrails.push(`<li><strong>${esc(human(src.action))}:</strong> ${esc(human(src.sku_category))} ${src.reallocated_inr > 0 ? `(reallocate ${inr(src.reallocated_inr)})` : "(hold organic)"} — ${esc(src.reason)}.</li>`);
      });
      if (brief.runner_up) {
        guardrails.push(`<li><strong>Runner-Up Fallback:</strong> ${esc(human(brief.runner_up.sku_category))} (Score ${Number(brief.runner_up.composite_score).toFixed(1)}, Net ${inr(brief.runner_up.net_contribution_per_order_inr)}/order) — ${esc(brief.runner_up.role)}.</li>`);
      }
      (brief.suppressed_decisions || []).slice(0, 3).forEach((sup) => {
        guardrails.push(`<li><strong>Blocked (${esc(human(sup.guardrail))}):</strong> ${esc(human(sup.sku_category))} — ${esc(sup.detail)}.</li>`);
      });
      document.getElementById("decisionGuardrailsList").innerHTML = guardrails.join("") || `<li>All categories clear within budget and stock guardrails.</li>`;

      // Horizon Roadmap
      renderHorizon();

      // Tab 1: Economics & Fatigue
      document.getElementById("economicsTbody").innerHTML = (plan.economics_and_fatigue || []).map((row) => `
        <tr>
          <td><strong>${esc(human(row.sku_category))}</strong></td>
          <td class="num">${Number(row.composite_score).toFixed(1)}</td>
          <td class="num">${inr(row.aov_inr)}</td>
          <td class="num">${Number(row.gross_margin_pct).toFixed(1)}%</td>
          <td class="num">${inr(row.promo_discount_inr)}</td>
          <td class="num">${inr(row.rider_cost_inr)}</td>
          <td class="num">${inr(row.blended_cac_inr)}</td>
          <td class="num" style="color:${row.net_contribution_per_order_inr > 0 ? 'var(--ok)' : 'var(--danger)'};font-weight:600;">${inr(row.net_contribution_per_order_inr)}</td>
          <td class="num">${Number(row.projected_iroas).toFixed(2)}x</td>
          <td class="num">${Number(row.ctr_7d_pct).toFixed(1)}% / ${Number(row.cvr_7d_pct).toFixed(1)}%</td>
          <td class="num">${Number(row.frequency_7d).toFixed(1)}x</td>
          <td>${statusText(row.fatigue_status)}<div style="font-size:11.5px;color:var(--ink-muted)">${esc(row.creative_action)}</div></td>
        </tr>
      `).join("");

      // Tab 2: 7-30d Supply & POs
      document.getElementById("supplyTbody").innerHTML = (plan.supply_readiness || []).map((row) => `
        <tr>
          <td><strong>${esc(human(row.sku_category))}</strong></td>
          <td>${statusText(row.readiness_status)}</td>
          <td class="num">${row.on_hand_units}</td>
          <td class="num">${row.in_transit_po_units}</td>
          <td class="num">${row.supplier_lead_days}</td>
          <td class="num">${row.projected_demand_7d}</td>
          <td class="num">${row.projected_demand_30d}</td>
          <td class="num">${Number(row.days_until_stockout).toFixed(1)}</td>
          <td class="num"><strong>${row.recommended_po_qty > 0 ? "+" + row.recommended_po_qty : "0"}</strong></td>
          <td class="mono">${esc(row.order_by_date_ist)}</td>
        </tr>
      `).join("");

      // Tab 3: Audience & Competitors
      const ac = plan.audience_and_competition || {};
      document.getElementById("audienceSummaryBanner").innerHTML = `
        <p><strong>Recommended Counter-Tactic:</strong> ${esc(ac.recommended_counter_tactic)}</p>
        <div class="horizon-kpis">
          <span>Active Users: <strong>${Number(ac.total_active_local_users || 0).toLocaleString("en-IN")}</strong></span>
          <span>Push Cap: <strong>${ac.avg_pushes_sent_7d} / ${ac.max_pushes_cap_7d} per 7d</strong></span>
          <span>Rival Pressure: ${statusText(ac.competitive_pressure)}</span>
        </div>
      `;
      document.getElementById("cohortsTbody").innerHTML = (ac.cohorts || []).map((c) => `
        <tr>
          <td><strong>${esc(c.cohort_name)}</strong></td>
          <td class="num">${Number(c.users).toLocaleString("en-IN")}</td>
          <td class="num">${Number(c.push_eligible_pct).toFixed(1)}%</td>
          <td class="num">${inr(c.avg_aov_inr)}</td>
          <td>${esc(c.recommended_channel)}</td>
        </tr>
      `).join("");
      document.getElementById("competitorsTbody").innerHTML = (ac.competitors || []).map((r) => `
        <tr>
          <td><strong>${esc(r.competitor)}</strong></td>
          <td>${statusText(r.active_promo_level)}</td>
          <td class="num">${Number(r.avg_discount_pct).toFixed(1)}%</td>
          <td class="num">${r.delivery_eta_min}</td>
          <td>${esc(human(r.focus_category))}</td>
        </tr>
      `).join("");

      // Tab 4: Sandbox sliders & 7-Factor attribution chart
      document.getElementById("simRain").value = w.precip_mm ?? 0;
      document.getElementById("simRainVal").textContent = Number(w.precip_mm ?? 0).toFixed(1);
      document.getElementById("simTemp").value = w.apparent_temp_c ?? 28;
      document.getElementById("simTempVal").textContent = Number(w.apparent_temp_c ?? 28).toFixed(1);
      document.getElementById("simAqi").value = w.us_aqi ?? 80;
      document.getElementById("simAqiVal").textContent = String(w.us_aqi ?? 80);

      const factorCols = [
        ["weather_aqi", "var(--c-weather)"],
        ["sports_schedule", "var(--c-sports)"],
        ["road_traffic", "var(--c-traffic)"],
        ["app_clickstream", "var(--c-click)"],
        ["pos_market_basket", "var(--c-basket)"],
        ["nearby_events_pois", "var(--c-nearby)"],
        ["wms_inventory_adj", "var(--c-wms)"],
      ];
      document.getElementById("attributionChart").innerHTML = recs.map((r) => {
        const bd = r.factor_breakdown || {};
        const segs = r.wms_gate_status === "SUPPRESSED_OUT_OF_STOCK"
          ? `<div class="bar-seg" style="width:100%;background:#fecaca;" title="Suppressed: Out of Stock"></div>`
          : factorCols.map(([k, color]) => {
              const val = Math.max(0, Number(bd[k] || 0));
              return val > 0 ? `<div class="bar-seg" style="width:${Math.min(100, val)}%;background:${color}" title="${k}: +${val}"></div>` : "";
            }).join("");
        return `<div class="bar-row">
          <div class="bar-label" title="${esc(r.sku_category)}">${esc(human(r.sku_category))}</div>
          <div class="bar-track">${segs}</div>
          <div class="bar-score">${Number(r.composite_score).toFixed(1)}</div>
        </div>`;
      }).join("");

      // Subgroups drilldown selector
      const catSel = document.getElementById("categoryDrillSelect");
      const prevCat = catSel.value;
      catSel.innerHTML = recs.map((r) => `<option value="${esc(r.sku_category)}">${esc(human(r.sku_category))}</option>`).join("");
      if (prevCat && recs.some((r) => r.sku_category === prevCat)) catSel.value = prevCat;
      renderSubgroupDrilldown();

      // POS Market Basket
      const rules = (sig.pos_market_basket || {}).top_rules || [];
      document.getElementById("basketsTbody").innerHTML = rules.map((b) => `<tr>
        <td>${esc(b.antecedent_name)} <span class="mono" style="color:var(--ink-muted)">(${esc(b.antecedent_sku)})</span></td>
        <td>${esc(b.consequent_name)} <span class="mono" style="color:var(--ink-muted)">(${esc(b.consequent_sku)})</span></td>
        <td>${esc(human(b.antecedent_category))} → ${esc(human(b.consequent_category))}</td>
        <td class="num">${(Number(b.support) * 100).toFixed(1)}%</td>
        <td class="num">${(Number(b.confidence) * 100).toFixed(1)}%</td>
        <td class="num"><strong>${Number(b.lift).toFixed(2)}x</strong></td>
      </tr>`).join("") || `<tr><td colspan="6">No association rules met support thresholds.</td></tr>`;

      // Clickstream
      const cs = sig.app_clickstream || {};
      document.getElementById("trendingTbody").innerHTML = (cs.trending_queries || []).map((q) => `<tr>
        <td><strong>${esc(q.query)}</strong></td>
        <td>${esc(human(q.sku_category))}</td>
        <td class="num">${q.searches_15m}</td>
        <td class="num">${Number(q.velocity_lift).toFixed(2)}x</td>
        <td class="num">${(Number(q.add_to_cart_rate) * 100).toFixed(1)}%</td>
      </tr>`).join("");
      document.getElementById("zeroResultTbody").innerHTML = (cs.zero_result_queries || []).map((q) => `<tr>
        <td><strong>${esc(q.query)}</strong></td>
        <td>${esc(human(q.sku_category))}</td>
        <td class="num">${q.misses_15m}</td>
        <td>${esc(q.actionable_gap || "Assortment gap")}</td>
      </tr>`).join("");

      // Sports, Traffic, POIs
      const matches = (sig.sports_schedule || {}).active_matches || [];
      document.getElementById("sportsTbody").innerHTML = matches.map((m) => `<tr>
        <td><strong>${esc(m.match_name)}</strong><div style="font-size:11.5px;color:var(--ink-muted)">${esc(m.league || "")} · ${esc(m.venue || "")}</div></td>
        <td>${statusText(m.phase)}</td>
        <td class="num">${Number(m.effective_intensity).toFixed(2)}</td>
      </tr>`).join("") || `<tr><td colspan="3">No active or upcoming matches in window.</td></tr>`;

      document.getElementById("trafficTbody").innerHTML = [
        ["Data Source", tr.data_source || "—"],
        ["Traffic Level", human(tr.traffic_level || "—")],
        ["Current Speed", `${tr.current_speed_kmh || 0} km/h`],
        ["Free-Flow Speed", `${tr.free_flow_speed_kmh || 0} km/h`],
        ["Congestion Index", Number(tr.congestion_index || 0).toFixed(2)],
        ["Rider Delay", `+${tr.estimated_rider_delay_min || 0} min`],
      ].map(([k, v]) => `<tr><td>${esc(k)}</td><td class="num">${esc(v)}</td></tr>`).join("");

      const pois = (sig.nearby_events_pois || {}).nearby_pois || [];
      document.getElementById("poisTbody").innerHTML = pois.map((p) => `<tr>
        <td><strong>${esc(p.poi_name)}</strong></td>
        <td>${esc(human(p.poi_type))}</td>
        <td class="num">${Number(p.distance_km).toFixed(1)}</td>
        <td class="num">${Number(p.crowd_index).toFixed(2)}</td>
      </tr>`).join("");
    }

    function renderSubgroupDrilldown() {
      const d = state.detail;
      if (!d) return;
      const cat = document.getElementById("categoryDrillSelect").value;
      const rec = (d.recommendations || []).find((r) => r.sku_category === cat);
      const rows = (rec && rec.top_subgroups) ? rec.top_subgroups : [];
      document.getElementById("subgroupsTbody").innerHTML = rows.map((s) => `<tr>
        <td><strong>${esc(human(s.sku_subgroup))}</strong></td>
        <td class="mono">${esc(s.sku_id)}</td>
        <td>${esc(s.sku_name)}</td>
        <td>${esc((s.variations || []).join(" · "))}</td>
        <td class="num">${Number(s.margin_pct).toFixed(1)}%</td>
        <td class="num">${s.available_qty}</td>
        <td>${statusText(s.stock_status)}</td>
      </tr>`).join("") || `<tr><td colspan="7">All subgroups currently out of stock for this category.</td></tr>`;
    }

    function renderSources() {
      document.getElementById("sourcesTbody").innerHTML = state.sources.map((s) => `<tr>
        <td><strong>${esc(s.name)}</strong></td>
        <td>${statusText(s.active_mode)}</td>
        <td class="mono">${esc(s.availability)}</td>
        <td class="mono">${esc(s.kafka_topic)}</td>
        <td>${esc(s.free_tier)}</td>
      </tr>`).join("");
    }

    async function loadCity(cityId, preferredPin) {
      showError("");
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
        `<option value="${esc(it.pin_code)}">${esc(it.pin_code)} — ${esc(it.zone_name)} (${esc(it.city_id)} · ${esc(it.cohort)})</option>`
      ).join("");

      const targetPin = (preferredPin && state.metroItems.some((i) => i.pin_code === preferredPin))
        ? preferredPin
        : (state.metroItems[0] ? state.metroItems[0].pin_code : "400050");
      pinSel.value = targetPin;
      await loadPinDetail(targetPin);
    }

    async function loadPinDetail(pinCode) {
      showError("");
      state.detail = await fetchJson(`/api/v1/assortment/signals/${encodeURIComponent(pinCode)}`);
      renderDetail();
    }

    // Event bindings
    document.getElementById("cityFilter").addEventListener("change", (e) => loadCity(e.target.value));
    document.getElementById("pinSelect").addEventListener("change", (e) => loadPinDetail(e.target.value));
    document.getElementById("categoryDrillSelect").addEventListener("change", renderSubgroupDrilldown);

    document.querySelectorAll(".seg-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        document.querySelectorAll(".seg-btn").forEach((b) => {
          b.classList.remove("active");
          b.setAttribute("aria-selected", "false");
        });
        btn.classList.add("active");
        btn.setAttribute("aria-selected", "true");
        state.horizon = btn.dataset.horizon;
        renderHorizon();
      });
    });

    document.querySelectorAll(".tab-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        document.querySelectorAll(".tab-btn").forEach((b) => {
          b.classList.remove("active");
          b.setAttribute("aria-selected", "false");
        });
        document.querySelectorAll(".panel").forEach((p) => p.classList.remove("active"));
        btn.classList.add("active");
        btn.setAttribute("aria-selected", "true");
        document.getElementById("tab-" + btn.dataset.tab).classList.add("active");
      });
    });

    // Clicking topnav "7-Factor Signals" opens the signals tab cleanly
    document.querySelector('.topnav a[href="#signals"]').addEventListener("click", () => {
      document.getElementById("signalsTabBtn").click();
    });

    document.querySelectorAll(".subtab-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        document.querySelectorAll(".subtab-btn").forEach((b) => b.classList.remove("active"));
        document.querySelectorAll(".subpanel").forEach((p) => p.classList.remove("active"));
        btn.classList.add("active");
        document.getElementById("subtab-" + btn.dataset.subtab).classList.add("active");
      });
    });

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
      const topCat = state.detail.strategic_plan.ad_brief.primary_category;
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

    document.getElementById("btnExportBrief").addEventListener("click", () => {
      const d = state.detail;
      if (!d || !d.strategic_plan) return;
      const payload = {
        schema_version: "geosurge.strategic_campaign_brief.v2",
        evaluated_at_utc: d.evaluated_at_utc,
        pin_code: d.pin_code,
        city_id: d.city_id,
        zone_name: d.zone_name,
        cohort: d.cohort,
        ad_brief: d.strategic_plan.ad_brief,
        horizons: d.strategic_plan.horizons,
        supply_alerts: (d.strategic_plan.supply_readiness || []).filter((s) => s.recommended_po_qty > 0),
      };
      downloadFile(`geosurge_campaign_brief_${d.pin_code}.json`, JSON.stringify(payload, null, 2), "application/json");
    });

    document.getElementById("btnExportPinCsv").addEventListener("click", () => {
      const d = state.detail;
      if (!d || !d.strategic_plan) return;
      const rows = (d.strategic_plan.economics_and_fatigue || []).map((e) => ({
        pin_code: d.pin_code,
        city_id: d.city_id,
        zone_name: d.zone_name,
        cohort: d.cohort,
        sku_category: e.sku_category,
        composite_score: e.composite_score,
        aov_inr: e.aov_inr,
        gross_margin_pct: e.gross_margin_pct,
        promo_discount_inr: e.promo_discount_inr,
        rider_cost_inr: e.rider_cost_inr,
        blended_cac_inr: e.blended_cac_inr,
        net_contribution_per_order_inr: e.net_contribution_per_order_inr,
        expected_net_profit_inr: e.expected_net_profit_inr,
        projected_iroas: e.projected_iroas,
        fatigue_status: e.fatigue_status,
        supply_status: e.supply_status,
      }));
      downloadFile(`geosurge_pin_economics_${d.pin_code}.csv`, toCsv(rows), "text/csv;charset=utf-8");
    });

    document.getElementById("btnExportMetroCsv").addEventListener("click", () => {
      const rows = state.metroItems.map((it) => ({
        pin_code: it.pin_code,
        city_id: it.city_id,
        zone_name: it.zone_name,
        cohort: it.cohort,
        verdict: it.strategic_verdict || "",
        primary_category: it.recommended_primary_range,
        primary_offer: it.primary_offer_title || "",
        daily_budget_inr: it.daily_budget_inr ?? 0,
        expected_net_profit_inr: it.expected_net_profit_inr ?? 0,
        evaluated_at_utc: it.evaluated_at_utc,
      }));
      downloadFile(`geosurge_metro_strategy_${state.city.toLowerCase()}.csv`, toCsv(rows), "text/csv;charset=utf-8");
    });

    loadCity("ALL", "400050").catch((err) => {
      showError(`Failed to load strategic signals: ${err.message}`);
    });
  </script>
</body>
</html>
"""
