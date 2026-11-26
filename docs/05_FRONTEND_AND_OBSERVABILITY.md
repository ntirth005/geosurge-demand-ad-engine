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
├── api_client.py          # Typed httpx wrapper calling FastAPI /api/v1/* (injects server-side X-API-Key on writes)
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
  1. Interactive **PyDeck / MapLibre bubble map** across all 30 Indian metro pin codes colored by `spike_score` (emerald `< 50`, amber `50–74`, crimson `>= 75`) with ring border distinguishing `TREATMENT` vs `CONTROL` and dark-store overload indicator when `live_capacity_utilization_pct >= 85%` or `is_store_unserviceable`.
  2. Clickable pin-code selector opening a **SHAP Driver Waterfall / Horizontal Bar Chart** rendered from `top_drivers_json` alongside the normalized `primary_driver_category` (`RAIN`/`HEAT`/`AQI`/`EVENT`) and `scoring_mode` (`LGBM` vs `COLD_START_PRIOR`).
  3. Live 15-minute hot POS velocity counter (`hot_orders_15m`), dark-store capacity utilization % & rider ETA readout, and current hysteresis status (`IDLE`, `BOOST_ACTIVE 1.85x · HOT_BEVERAGES_RAINWEAR`, `COOLDOWN`).

### View 2: Hysteresis Rule Configurator & Approval Queue (`views/rule_builder.py`)
* **Endpoints:** `GET /api/v1/rules`, `POST /api/v1/rules`, `PATCH /api/v1/rules/{rule_id}`, `DELETE /api/v1/rules/{rule_id}`, `POST /api/v1/rules/evaluate`, `GET /api/v1/approvals`, `POST /api/v1/approvals/{approval_id}/decision`
* **Visual Elements:**
  1. Validated rule-creation form enforcing client- and server-side hysteresis gap (`reset_threshold <= trigger_threshold - 10`), platform selector (`META`, `GOOGLE`, `BOTH`), **Driver Filter** (`ANY`, `RAIN`, `HEAT`, `AQI`, `EVENT`), **Target SKU/Creative Theme** (e.g. `HOT_BEVERAGES_RAINWEAR`, `COLD_DRINKS_SUMMER`, `AIR_CARE_INDOOR`), **Execution Mode** (`SHADOW`, `APPROVAL_REQUIRED`, `AUTONOMOUS`) + `approval_ttl_minutes`, cooldown slider (`15–360 min`), and `max_multiplier` (`1.05x–2.50x`).
  2. Visual **Hysteresis Band Diagram** illustrating the deadband between Trigger and Reset thresholds so evaluators immediately understand how GeoSurge prevents bid flapping.
  3. **Pending Boost Approvals Queue:** Surfaces active `APPROVAL_REQUIRED` proposals with countdown TTL, projected hourly spend, SHAP driver summary, and 1-click **Approve** / **Reject** buttons calling `POST /api/v1/approvals/{approval_id}/decision`.
  4. One-click **"Evaluate Rules Now"** button calling `POST /api/v1/rules/evaluate` during live demonstrations (authenticating server-side via `X-API-Key` from `dashboard` env/Streamlit secrets; no `/internal/*` secret exposed client-side, and gracefully displays read-only notice if `READONLY_DEMO_MODE=true`).

### View 3: Webhook Audit Trail & Ad Sandbox Inspector (`views/webhook_audit.py`)
* **Endpoints:** `GET /api/v1/webhooks/logs` & `GET http://ad-sandbox:8001/sandbox/campaigns` (proxied via `GET /api/v1/webhooks/sandbox-campaigns`)
* **Visual Elements:**
  1. Filterable audit table showing `created_at_utc` (rendered in IST), `pin_code`, `cohort`, `sku_theme`, `action` (`BOOST_START`, `BOOST_RESET`, `SUPPRESSED_CONTROL`, `SUPPRESSED_BUDGET_CAP`, `SUPPRESSED_SUPPLY_CONSTRAINED`, `SHADOW_SIMULATED`, `APPROVAL_PENDING`), `http_status`, `attempt_count`, and `latency_ms` (including recommended adjacent `TREATMENT` spillover pins when supply-constrained).
  2. Expandable JSON payload drawer displaying the exact Meta v27.0 / Google Ads v26 request body (with `sku_theme` adset routing), `Idempotency-Key`, and verified `X-GeoSurge-Signature` badge.
  3. Live **Ad Sandbox State Table** proving real-time budget mutations in INR paise and active `sku_theme` per pin code.

### View 4: Geo-Holdout Incrementality & iROAS Analyzer (`views/iroas_analytics.py`)
* **Endpoints:** `GET /api/v1/analytics/incrementality?city_id=...&window_days=7`
* **Visual Elements:**
  1. Side-by-side Treatment (`15 pins`) vs. Control (`15 pins`) cumulative GMV and normalized orders-per-baseline-unit chart.
  2. Statistical significance card displaying **iROAS**, **Incremental GMV (INR)**, **Incremental Ad Spend (INR)**, **Lift %**, **Welch's $t$-statistic**, and **$p$-value** badge (`Statistically Significant p < 0.05` vs `Insufficient Power`).

---

## 5.3 Geo-Holdout Incrementality Mathematics (`engine/routers/analytics.py`)

To avoid bias from baseline size differences across pin codes, GeoSurge normalizes hourly GMV by each pin code's static baseline capacity $B_p \cdot \text{AOV}_p$ (`baseline_hourly_orders * avg_order_value_inr` looked up from `shared/pincodes.json` / `geo_holdout_assignments`):

1. **Normalized Pin-Hour Revenue Index ($r_{p,t}$) & Pin-Level Mean ($\bar{r}_p$):**
   $$r_{p,t} = \frac{\text{actual\_gmv\_inr}_{p,t}}{B_p \cdot \text{AOV}_p}, \qquad \bar{r}_p = \frac{1}{H_p} \sum_{t=1}^{H_p} r_{p,t}$$
2. **Treatment vs. Control Mean Lift:**
   $$\text{Lift \%} = \frac{\bar{r}_{\text{treatment}} - \bar{r}_{\text{control}}}{\max(\bar{r}_{\text{control}}, 10^{-6})} \times 100$$
3. **Incremental GMV & Incremental ROAS (iROAS):**
   $$\text{Incremental GMV} = \sum_{p \in T} \left(\text{GMV}_p - H_p \cdot B_p \cdot \text{AOV}_p \cdot \bar{r}_{\text{control}}\right), \qquad \text{iROAS} = \frac{\text{Incremental GMV}}{\max(\text{Incremental Ad Spend}_T, 1.0)}$$
   *(where $H_p$ is the number of observed hours for pin $p$ in the selected window, ensuring multi-day windows are scaled accurately).*
4. **Welch's Two-Sample $t$-Test (Pin-Level Independent Units):**
   Computed across pin-level means $\bar{r}_p$ (`N = 15` Treatment vs. `N = 15` Control, or `5 vs 5` per city) via `scipy.stats.ttest_ind(treatment_pin_means, control_pin_means, equal_var=False)` to avoid hourly autocorrelation inflating false-positive significance.

---

## 5.4 Unified Observability & Health Monitoring

Every Python service (`ingestion/`, `lakehouse/`, `forecasting/`, `engine/`, `ad_sandbox/`) emits **structured JSON logs** (`structlog` / Python JSON formatter) with keys: `ts_utc`, `service`, `level`, `pin_code`, `trace_id`, `event`, `latency_ms`.

`GET /api/v1/system/health` aggregates six real-time health probes (2-second timeout each):
1. **Kafka 4.4.0 & Spark Checkpoint Lag:** Broker metadata reachability + partition lag derived from Spark Structured Streaming checkpoint offsets (`/var/lib/spark-checkpoints/bronze/orders/` and `/var/lib/spark-checkpoints/hot-clickhouse/`, mounted `:ro` from `spark_checkpoints`) vs. Kafka end offsets (since Spark does not commit to Kafka consumer groups).
2. **Iceberg REST + SeaweedFS S3:** `GET http://iceberg-rest:8181/v1/config` + S3 bucket head check.
3. **ClickHouse:** `SELECT max(scored_at_utc) FROM geosurge_olap.gold_demand_scores` → reports `latest_score_age_sec` (warns if `> 4500s`) and `hot_orders_minute` freshness.
4. **PostgreSQL 17:** `SELECT 1` + active pool connections.
5. **Ad Sandbox:** `GET http://ad-sandbox:8001/sandbox/health` (or in-process health check when `CLOUD_LITE_EMBED_SANDBOX=true`).
6. **DLQ Alarm:** Count of messages in `dlq.ingestion.errors` within the last 1 hour (`WARN` if `> 0`).
*(In `DEPLOYMENT_MODE=cloud_lite`, unconfigured streaming/lakehouse components report `"status": "skipped"` rather than `"unhealthy"`, so `overall_status` stays `"healthy"` when Postgres, recent scores, and the embedded sandbox are operational.)*

### Production Metrics & Alerting Hooks
* **Prometheus Metrics (`GET /metrics` on `engine:8000`):** Exposes counters and histograms (`geosurge_boost_transitions_total{action,city_id}`, `geosurge_webhook_dispatch_duration_seconds`, `geosurge_webhook_failures_total`, `geosurge_latest_score_age_seconds`, `geosurge_dlq_messages_1h`) ready for Grafana Cloud / Prometheus scraping without external agent overhead.
* **Proactive Alerting (`ALERT_WEBHOOK_URL`):** Optional Slack/Discord/PagerDuty incoming webhook fired by `engine/` on three critical conditions: (1) `latest_score_age_sec > 4500` (hourly scoring pipeline stalled), (2) any webhook reaches `delivery_status = 'FAILED'` after 5 retries, or (3) `dlq.ingestion.errors` receives new messages.

