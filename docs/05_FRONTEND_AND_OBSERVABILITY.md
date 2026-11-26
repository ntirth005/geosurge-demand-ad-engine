# Document 5: Frontend Command Center, Geo-Holdout & Observability

> **Repository:** `geosurge-demand-ad-engine` (**GeoSurge**)
> **Owned By:** Merged Data, ML & UI Squad (Teammates 2 & 3)
> **Build Stage:** Stage 4 (Steps 4.1–4.2)

---

## 5.1 Strictly Decoupled Streamlit 1.67.0 Architecture (`dashboard/`)

Per **Guardrail #9**, `dashboard/` is a pure HTTP client of `engine:8000` (`API_BASE_URL`). It MUST NEVER connect directly to ClickHouse, PostgreSQL, Iceberg, or Kafka.

```text
dashboard/
├── app.py                 # Navigation router, global city/auto-refresh sidebar, theme config
├── api_client.py          # Typed httpx wrapper calling FastAPI /api/v1/* + /sandbox/* proxy
├── views/
│   ├── geo_heatmap.py     # View 1: Live Indian Metro Geo-Heatmap + SHAP Driver Drilldown
│   ├── rule_builder.py    # View 2: Hysteresis Rule Configurator & Live State Matrix
│   ├── webhook_audit.py   # View 3: HMAC Audit Trail + Built-In Ad Sandbox Campaign Inspector
│   └── iroas_analytics.py # View 4: Geo-Holdout Treatment vs. Control iROAS & Welch's t-test
└── components/
    └── health_banner.py   # Live system health strip consuming /api/v1/system/health
```

### Streamlit 1.67.0 Features Utilized
* `st.grid` responsive card grids for top-level KPI tiles (Active Boosts, Max Spike Score, Live 15m Orders, Verified iROAS Lift).
* `st.fragment(run_every="15s")` for zero-flicker partial auto-refresh on View 1 and the Health Banner without resetting user form inputs on View 2.
* `st.echarts_chart` / `pydeck` scatter/hexagon map centered dynamically on Bengaluru (`12.97, 77.59`), Mumbai (`19.08, 72.88`), or Delhi NCR (`28.61, 77.21`).

---

## 5.2 Four Core Command Center Views & API Bindings

### View 1: Live Demand Geo-Heatmap & SHAP Explainability (`views/geo_heatmap.py`)
* **Endpoints:** `GET /api/v1/geo/heatmap?city_id=...` & `GET /api/v1/spikes/live?city_id=...`
* **Visual Elements:**
  1. Interactive **PyDeck / MapLibre bubble map** across all 30 Indian metro pin codes colored by `spike_score` (emerald `< 50`, amber `50–74`, crimson `>= 75`) with ring border distinguishing `TREATMENT` vs `CONTROL`.
  2. Clickable pin-code selector opening a **SHAP Driver Waterfall / Horizontal Bar Chart** rendered from `top_drivers_json` (e.g., `+48.2 orders from Heavy Rainfall 18.6 mm/hr`, `+16.5 orders from 3h Accumulation`).
  3. Live 15-minute hot POS velocity counter (`hot_orders_15m`) alongside current hysteresis badge (`IDLE`, `BOOST_ACTIVE 1.85x`, `COOLDOWN`).

### View 2: Hysteresis Rule Configurator (`views/rule_builder.py`)
* **Endpoints:** `GET /api/v1/rules`, `POST /api/v1/rules`, `PATCH /api/v1/rules/{rule_id}`, `DELETE /api/v1/rules/{rule_id}`
* **Visual Elements:**
  1. Validated rule-creation form enforcing client- and server-side hysteresis gap (`reset_threshold <= trigger_threshold - 10`), platform selector (`META`, `GOOGLE`, `BOTH`), cooldown slider (`15–360 min`), and `max_multiplier` (`1.05x–2.50x`).
  2. Visual **Hysteresis Band Diagram** illustrating the deadband between Trigger and Reset thresholds so evaluators immediately understand how GeoSurge prevents bid flapping.
  3. One-click **"Evaluate Rules Now"** button calling `POST /internal/evaluate-now` during live demonstrations.

### View 3: Webhook Audit Trail & Ad Sandbox Inspector (`views/webhook_audit.py`)
* **Endpoints:** `GET /api/v1/webhooks/logs` & `GET http://ad-sandbox:8001/sandbox/campaigns` (proxied via `GET /api/v1/webhooks/sandbox-campaigns`)
* **Visual Elements:**
  1. Filterable audit table showing `created_at_utc` (rendered in IST), `pin_code`, `cohort`, `action` (`BOOST_START`, `BOOST_RESET`, `SUPPRESSED_CONTROL`, `SUPPRESSED_BUDGET_CAP`), `http_status`, `attempt_count`, and `latency_ms`.
  2. Expandable JSON payload drawer displaying the exact Meta v27.0 / Google Ads v18 request body, `Idempotency-Key`, and verified `X-GeoSurge-Signature` badge.
  3. Live **Ad Sandbox State Table** proving real-time budget mutations in INR paise.

### View 4: Geo-Holdout Incrementality & iROAS Analyzer (`views/iroas_analytics.py`)
* **Endpoints:** `GET /api/v1/analytics/incrementality?city_id=...&window_days=7`
* **Visual Elements:**
  1. Side-by-side Treatment (`15 pins`) vs. Control (`15 pins`) cumulative GMV and normalized orders-per-baseline-unit chart.
  2. Statistical significance card displaying **iROAS**, **Incremental GMV (INR)**, **Incremental Ad Spend (INR)**, **Lift %**, **Welch's $t$-statistic**, and **$p$-value** badge (`Statistically Significant p < 0.05` vs `Insufficient Power`).

---

## 5.3 Geo-Holdout Incrementality Mathematics (`engine/routers/analytics.py`)

To avoid bias from baseline size differences across pin codes, GeoSurge normalizes hourly GMV by each pin code's static baseline capacity $B_p$ (`baseline_hourly_orders * avg_order_value_inr`):

1. **Normalized Pin-Hour Revenue Index ($r_{p,t}$):**
   $$r_{p,t} = \frac{\text{actual\_gmv\_inr}_{p,t}}{B_p \cdot \text{AOV}_p}$$
2. **Treatment vs. Control Mean Lift:**
   $$\text{Lift \%} = \frac{\bar{r}_{\text{treatment}} - \bar{r}_{\text{control}}}{\max(\bar{r}_{\text{control}}, 10^{-6})} \times 100$$
3. **Incremental GMV & Incremental ROAS (iROAS):**
   $$\text{Incremental GMV} = \sum_{p \in T} \left(\text{GMV}_p - \text{BaselineGMV}_p \cdot \bar{r}_{\text{control}}\right), \qquad \text{iROAS} = \frac{\text{Incremental GMV}}{\max(\text{Incremental Ad Spend}_T, 1.0)}$$
4. **Welch's Two-Sample $t$-Test (Unequal Variances):**
   Computed via `scipy.stats.ttest_ind(treatment_series, control_series, equal_var=False)` to output exact `t_stat` and two-tailed `p_value`.

---

## 5.4 Unified Observability & Health Monitoring

Every Python service (`ingestion/`, `lakehouse/`, `forecasting/`, `engine/`, `ad_sandbox/`) emits **structured JSON logs** (`structlog` / Python JSON formatter) with keys: `ts_utc`, `service`, `level`, `pin_code`, `trace_id`, `event`, `latency_ms`.

`GET /api/v1/system/health` aggregates six real-time health probes (2-second timeout each):
1. **Kafka 4.4.0:** Broker metadata reachability + consumer group lag for `cg-bronze-orders` and `cg-hot-clickhouse`.
2. **Iceberg REST + SeaweedFS S3:** `GET http://iceberg-rest:8181/v1/config` + S3 bucket head check.
3. **ClickHouse:** `SELECT max(scored_at_utc) FROM geosurge_olap.gold_demand_scores` → reports `latest_score_age_sec` (warns if `> 4500s`).
4. **PostgreSQL 17:** `SELECT 1` + active pool connections.
5. **Ad Sandbox:** `GET http://ad-sandbox:8001/sandbox/health`.
6. **DLQ Alarm:** Count of messages in `dlq.ingestion.errors` within the last 1 hour (`WARN` if `> 0`).
