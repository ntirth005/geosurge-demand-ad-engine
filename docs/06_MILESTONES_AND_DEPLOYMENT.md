# Document 6: Stage-by-Stage Milestones, Docker Profiles & Cloud Deployment

> **Repository:** `geosurge-demand-ad-engine` (**GeoSurge**)
> **Document Role:** Master implementation runbook — 17 atomic micro-steps (`Step 1.1` → `Step 4.4`), Docker Compose profiles, 3-Laptop LAN cluster override, E2E Mumbai Monsoon demo script, and Dual Cloud Deployment Blueprints (Path A + Path B).

---

## 6.1 Complete Option B Directory Blueprint

```text
geosurge-demand-ad-engine/
├── HANDOFF.md
├── README.md
├── AGENT.md
├── .gitignore
├── .env.example
├── pyproject.toml
├── docker-compose.yml
├── docker-compose.lan.yml
├── docker-compose.prod.yml           # Production overrides (restart policies, log rotation, Caddy, localhost binds)
├── .github/
│   └── workflows/
│       ├── ci.yml                    # Lint (ruff), pytest (unit + holdout leakage gate), Docker build checks
│       └── cloud_lite_refresh.yml    # [Path B] 3-hourly Open-Meteo + LightGBM scoring cron
├── docs/
│   ├── 01_SYSTEM_ARCHITECTURE.md
│   ├── 02_DATA_PIPELINE_AND_STORAGE.md
│   ├── 03_ML_FORECASTING_ENGINE.md
│   ├── 04_API_AND_TRIGGER_ENGINE.md
│   ├── 05_FRONTEND_AND_OBSERVABILITY.md
│   ├── 06_MILESTONES_AND_DEPLOYMENT.md
│   └── 07_OPTIONAL_TYPESCRIPT_SAAS_UI.md
├── shared/
│   ├── __init__.py
│   ├── pincodes.json                 # 30 Indian metro pin codes (15 Treatment / 15 Control + spillover_pin_codes)
│   ├── events_calendar_2026.json     # Indian festivals & IPL match windows
│   ├── schemas.py                    # Frozen Pydantic v2 event, SignalEnvelopeModel & API models
│   ├── signal_envelope.py            # Canonical SignalEnvelope v1.0, 11-connector registry & 7-pillar decay scorer
│   ├── live_signal_collectors.py     # Keyless live web collectors (Open-Meteo 7d+2d, Google News RSS, Trends RSS)
│   ├── seven_pillar_runtime.py       # Cached 7-pillar runtime, 6-preset injector, stock-cover & conclusion diff
│   ├── causal_demand.py              # Single source of truth for POS causal physics & Cold-Start Prior
│   └── pos_adapters.py               # Normalizers for Native, Shopify, Petpooja & UrbanPiper POS webhooks
├── infra/
│   ├── kafka/init_topics.sh          # Creates all 13 KRaft topics idempotently (4 core + 9 signals.*)
│   ├── seaweedfs/init_bucket.sh      # Creates s3://geosurge-warehouse (+ s3_config.json IAM)
│   ├── iceberg/init_tables.sql       # Bronze (incl. signal_events_raw) / Silver / Gold Iceberg 1.12.0 DDL
│   ├── clickhouse/01_init_olap.sql   # ClickHouse geosurge_olap tables (incl. live_pillar_signals) & view
│   ├── postgres/
│   │   ├── 00_create_databases.sh    # Idempotently creates airflow_meta & iceberg_meta DBs
│   │   ├── 01_init_oltp.sql          # Postgres 17 geosurge_oltp DDL + 30-pin & 60-campaign seeds
│   │   └── 02_cloud_lite_olap.sql    # [Path B] Postgres analytical mirror tables for ANALYTICS_BACKEND=postgres
│   └── caddy/Caddyfile               # Auto-HTTPS reverse proxy + /internal/* block + rate limits
├── ingestion/
│   ├── Dockerfile                    # Shared geosurge-connectors:latest image + /tmp/connector.healthy HEALTHCHECK
│   ├── base_connector.py             # BaseSignalConnector (SIGTERM flush, DLQ, heartbeat writer)
│   ├── connector_main.py             # Unified 11-connector CLI dispatcher (--connector <name>)
│   ├── weather_poller.py             # Batched Open-Meteo (past_days=7, forecast_days=2) -> weather.raw + signals.weather.momentum
│   ├── events_feeder.py              # Local events & IPL stream producer
│   ├── pos_simulator.py              # Closed-loop causal POS stream generator
│   ├── sports_schedule_poller.py     # Live/curated cricket & football fixture connector
│   ├── traffic_poller.py             # Live TomTom/HERE or deterministic traffic congestion connector
│   ├── wms_inventory_feeder.py       # Dark-store 39-subgroup WMS inventory connector
│   ├── clickstream_simulator.py      # Rolling 15m app search & clickstream connector
│   ├── nearby_events_poller.py       # Nager.Date / Ticketmaster / OSM POI connector
│   ├── civic_news_connector.py       # Keyless Google News RSS civic disruption connector
│   ├── search_trends_connector.py    # Keyless Google Trends India RSS search intent connector
│   └── market_pulse_connector.py     # Weather-coupled competitor ETA & pricing pressure connector
├── lakehouse/
│   ├── Dockerfile                    # apache/spark:4.1.4-python3 + Iceberg 1.12.0 jars cached (build context: .)
│   ├── spark_session.py              # Shared Iceberg REST + SeaweedFS SparkSession builder
│   ├── stream_kafka_to_bronze.py     # spark-bronze (:4040): 3 core streams + Query 4 signals.* -> signal_events_raw
│   ├── stream_hot_signals_to_clickhouse.py # spark-hot-olap (:4041): 5s POS + 10s signals.* -> ClickHouse
│   ├── stream_hot_actuals_to_clickhouse.py # Legacy single-stream POS runner (preserved)
│   └── batch_medallion_silver_gold.py      # Hourly MERGE INTO Silver & Gold
├── forecasting/
│   ├── backfill.py                   # 90-day real Open-Meteo archive + causal POS backfill
│   ├── features.py                   # Exact 30-feature spatio-temporal transformer
│   ├── train.py                      # Chronological LightGBM trainer + WAPE/Precision@10%
│   └── score.py                      # Counterfactual spike score + SHAP -> Iceberg & ClickHouse
├── dags/
│   ├── Dockerfile                    # Extends apache/airflow:3.4.0 (+ ML libs + DockerOperator)
│   ├── dag_hourly_medallion_and_score.py
│   └── dag_weekly_retrain_and_compact.py
├── engine/
│   ├── Dockerfile
│   ├── main.py
│   ├── config.py
│   ├── migrations/                   # Alembic schema migrations for zero-downtime Postgres upgrades
│   ├── db/{postgres.py, clickhouse.py, analytics_repo.py, models.py}
│   ├── routers/{spikes.py, rules.py, approvals.py, ingest.py, webhooks.py, analytics.py, assortment.py, system.py, internal.py}
│   └── services/{hysteresis.py, adapters.py, dispatcher.py, assortment_service.py}
├── ad_sandbox/
│   ├── Dockerfile
│   └── main.py                       # Meta v27.0 & Google Ads v26 HMAC receiver
├── src/                              # React 19 + TypeScript + Tailwind Command Center (:3000)
│   ├── components/{SignalImpactWorkspace.tsx, StrategicBriefView.tsx, ...}
│   └── lib/{types.ts, apiClient.ts, signalImpactLogic.ts, signalImpactLogic.test.ts}
├── server.ts                         # Express + Vite server (:3000) proxying Python bridge (:3099)
├── dashboard/
│   ├── Dockerfile
│   ├── app.py
│   ├── api_client.py
│   ├── components/health_banner.py
│   └── views/{geo_heatmap.py, rule_builder.py, webhook_audit.py, iroas_analytics.py, product_assortment.py}
├── scripts/
│   ├── preview_server.py             # Lightweight Python HTTP bridge (:3099) for local/preview Command Center
│   ├── simulate_mumbai_monsoon.py    # One-command E2E monsoon storm demo & chaos harness
│   ├── bench_clickhouse.py           # Measures p95 OLAP heatmap latency
│   └── cloud_lite_seed.py            # Polls Open-Meteo + runs pinned .joblib for $0 PaaS Cloud-Lite mode
└── tests/
    ├── test_shared_schemas.py
    ├── test_signal_connectors.py
    ├── test_lakehouse_pipeline.py
    ├── test_seven_pillar_api.py
    ├── test_lakehouse_contracts.py
    ├── test_forecasting_pipeline.py
    ├── test_hysteresis_and_holdout.py
    └── test_e2e_monsoon_flow.py
```

---

## 6.2 Atomic 17-Step Execution Plan (Stages 1 → 4)

> Follow `AGENT.md` Section 3 strictly: implement **one step at a time**, pass the **Verification Gate**, log `[BENCHMARK]` metrics if flagged, update `AGENT.md`, and run the exact **Commit Command**.

### STAGE 1 — Infrastructure, Shared Contracts & Streaming Ingestion

#### Step 1.1: Repository Bootstrap, Shared Schemas & 30 Indian Metro Pin Codes
* **Files:** `.gitignore`, `.env.example`, `pyproject.toml`, `shared/pincodes.json`, `shared/events_calendar_2026.json`, `shared/schemas.py`, `shared/causal_demand.py`, `shared/pos_adapters.py`, `tests/test_shared_schemas.py`.
* **Verification Gate:** `pytest tests/test_shared_schemas.py -v` (asserts 30 unique pin codes, exact 15/15 Treatment/Control balance, 10 pins per city, `spillover_pin_codes` contain zero `CONTROL` pins, valid Pydantic validation, and Shopify/Petpooja/UrbanPiper order normalization).
* **Commit:** `feat(shared): bootstrap repo, 30 metro pin codes, schemas, POS adapters and causal demand model [Step 1.1]`

#### Step 1.2: Core Infrastructure Stack (`docker-compose.yml` `core` Profile)
* **Files:** `docker-compose.yml` (`kafka` 4.4.0 KRaft, `seaweedfs-s3` with `-s3.config` and without host `:8080`, `iceberg-rest` `tabulario/iceberg-rest` backed by Postgres, `clickhouse`, `postgres` 17 — all with explicit `mem_limit` caps, `healthcheck` probes, named persistent volumes, log rotation, one-shot `restart: "no"` init containers `kafka-init` & `seaweedfs-init`, and root build `context: .` for services needing `shared/`), `infra/kafka/init_topics.sh`, `infra/seaweedfs/init_bucket.sh`, `infra/clickhouse/01_init_olap.sql`, `infra/postgres/00_create_databases.sh`, `infra/postgres/01_init_oltp.sql`.
* **Verification Gate:** `docker compose --profile core up -d` succeeds cleanly on a blank volume with healthy status on all 5 services, 4 Kafka topics listed, `geosurge-warehouse` bucket reachable, ClickHouse `geosurge_olap` tables & view created, Postgres `geosurge_oltp` (30 seeded pins + 60 default sandbox campaigns) + `airflow_meta` + `iceberg_meta` initialized.
* **Commit:** `infra(core): add docker-compose core profile and kafka/s3/olap/oltp init scripts [Step 1.2]`

#### Step 1.3: Live Ingestion Connectors (`ingestion/`) `[BENCHMARK]`
* **Files:** `ingestion/Dockerfile`, `ingestion/weather_poller.py`, `ingestion/events_feeder.py`, `ingestion/pos_simulator.py`.
* **Verification Gate:** Run pollers for 60 seconds; verify all 30 pin codes fetched in **1 batched Open-Meteo Weather call + 1 AQI call**, messages appear in `weather.raw.hourly`, `events.local.feed`, and `orders.pos.stream`, and malformed test record routes to `dlq.ingestion.errors`.
* **Benchmark to Log:** Open-Meteo batched HTTP call count & daily quota % (`README.md` Section 6).
* **Commit:** `feat(ingestion): add batched Open-Meteo poller, events feeder and causal POS simulator [Step 1.3]`

#### Step 1.4: PySpark 4.1.4 Streaming to Iceberg 1.12.0 Bronze Tables `[BENCHMARK]`
* **Files:** `lakehouse/Dockerfile` (extends `apache/spark:4.1.4-python3`, pre-caches `iceberg-spark-runtime-4.1_2.13:1.12.0` + `iceberg-aws-bundle:1.12.0`), `infra/iceberg/init_tables.sql`, `lakehouse/spark_session.py`, `lakehouse/stream_kafka_to_bronze.py` + `streaming` profile in `docker-compose.yml`.
* **Verification Gate:** Start `streaming` profile for 2 minutes; query `SELECT count(*) FROM geosurge_lake.bronze.weather_raw` and `bronze.pos_orders` via Spark SQL → non-zero rows with Parquet files persisted inside SeaweedFS `s3://geosurge-warehouse/`.
* **Benchmark to Log:** Kafka → Bronze Iceberg p95 micro-batch latency (`README.md` Section 6).
* **Commit:** `data(lakehouse): add PySpark 4.1.4 Kafka-to-Iceberg 1.12.0 Bronze streaming job [Step 1.4]`

---

### STAGE 2 — Medallion Lakehouse ETL & ClickHouse OLAP Serving

#### Step 2.1: Hot-Path POS Stream to ClickHouse (`< 10s` Visibility) `[BENCHMARK]`
* **Files:** `lakehouse/stream_hot_actuals_to_clickhouse.py`.
* **Verification Gate:** Stream POS events for 90 seconds; query `SELECT city_id, sum(order_count) FROM geosurge_olap.hot_orders_minute GROUP BY city_id` → confirms BLR/BOM/DEL rows arriving within `< 10s`.
* **Benchmark to Log:** End-to-end POS Kafka → ClickHouse visibility latency.
* **Commit:** `data(lakehouse): add hot-path PySpark POS stream to ClickHouse OLAP [Step 2.1]`

#### Step 2.2: Hourly Incremental Medallion Silver & Gold Batch Job
* **Files:** `lakehouse/batch_medallion_silver_gold.py`.
* **Verification Gate:** Execute `batch_medallion_silver_gold.py --lookback-hours 6` twice consecutively; verify `silver.spatiotemporal_hourly` and `gold.hourly_demand_features` populate cleanly AND the second run produces **zero duplicate `(pin_code, hour_utc)` keys** (idempotent `MERGE INTO`).
* **Commit:** `data(lakehouse): implement idempotent MERGE INTO Bronze-Silver-Gold Medallion ETL [Step 2.2]`

#### Step 2.3: ClickHouse OLAP Views & Sub-50ms Benchmark `[BENCHMARK]`
* **Files:** `scripts/bench_clickhouse.py`, ClickHouse sync logic inside `batch_medallion_silver_gold.py`.
* **Verification Gate:** Run `python scripts/bench_clickhouse.py --iterations 100` against `geosurge_olap.gold_demand_scores` (seeded with 30 pins × 24h); verify p95 latency `< 50 ms`.
* **Benchmark to Log:** ClickHouse 30-pin heatmap aggregation p95 latency.
* **Commit:** `perf(lakehouse): verify ClickHouse OLAP serving layer and capture p95 latency benchmark [Step 2.3]`

#### Step 2.4: Stage 2 Lakehouse Contract & Snapshot Verification Suite
* **Files:** `tests/test_lakehouse_contracts.py`.
* **Verification Gate:** `pytest tests/test_lakehouse_contracts.py -v` passes (verifies Iceberg snapshot history, zero null keys in Silver/Gold, UTC timestamp enforcement, ClickHouse schema alignment).
* **Commit:** `test(lakehouse): add Stage 2 Iceberg and ClickHouse contract test suite [Step 2.4]`

---

### STAGE 3 — Counterfactual ML Engine, Airflow 3.4, FastAPI & Ad-Trigger Engine

#### Step 3.1: 90-Day Real Open-Meteo Archive Backfill & Causal Dataset Builder
* **Files:** `forecasting/backfill.py`.
* **Verification Gate:** Run `python -m forecasting.backfill --days 90`; verify `~64,800` hourly rows (30 pins × 90 days × 24h) written cleanly into **both** `geosurge_lake.silver.spatiotemporal_hourly` and `geosurge_lake.gold.hourly_demand_features` (including historical Treatment storm-boost episodes for geo-holdout power and Day-1 7-day lag history) with real archived weather/AQI + causal POS orders.
* **Commit:** `ml(forecasting): add 90-day Open-Meteo archive backfill and causal POS dataset builder [Step 3.1]`

#### Step 3.2: 30-Feature Builder, Counterfactual LightGBM Trainer & SHAP Scorer `[BENCHMARK]`
* **Files:** `forecasting/features.py`, `forecasting/train.py`, `forecasting/score.py`, `tests/test_forecasting_pipeline.py`.
* **Verification Gate:** Run `python -m forecasting.train` then `python -m forecasting.score --horizon-hours 24` then `pytest tests/test_forecasting_pipeline.py -v`. Assert holdout WAPE `< 12.0%`, Precision@Top-10% `> 0.80` (beating seasonal naive baseline), valid `top_drivers_json` + `primary_driver_category` SHAP output, `720` scored rows (30 pins × 24h) synced to ClickHouse `gold_demand_scores`, AND an explicit **synthetic `< 14`-day Silver history unit fixture** (since Step 3.1 backfills 90 days for all 30 pins) asserting `COLD_START_PRIOR` populates `predicted_orders`, `counterfactual_baseline_orders`, `spike_score`, and auto-switches to `LGBM` at `>= 14` days.
* **Benchmark to Log:** Holdout WAPE, RMSE, Precision@Top-10% vs. Seasonal Naive Baseline.
* **Commit:** `ml(forecasting): implement 30-feature counterfactual LightGBM trainer, SHAP scorer and cold-start prior [Step 3.2]`

#### Step 3.3: Apache Airflow 3.4.0 Orchestration (`ml-batch` Profile & TaskFlow DAGs)
* **Files:** `dags/Dockerfile`, `dags/dag_hourly_medallion_and_score.py`, `dags/dag_weekly_retrain_and_compact.py`, `ml-batch` profile in `docker-compose.yml` (custom Airflow 3.4.0 image, `airflow-apiserver` + `airflow-scheduler` + `airflow-dag-processor` + `airflow db migrate` init + `/var/run/docker.sock` for `DockerOperator` → `spark-runner`, `3072m` total cap).
* **Verification Gate:** `docker compose --profile core --profile ml-batch up -d`; verify both DAGs parse with zero import errors in Airflow 3.4 UI (`:8080`) and trigger a successful manual run of `dag_hourly_medallion_and_score`.
* **Commit:** `feat(dags): add Airflow 3.4.0 hourly medallion-scoring and weekly retrain-compact DAGs [Step 3.3]`

#### Step 3.4: FastAPI Core REST API & PostgreSQL 17 OLTP Layer (`engine/`)
* **Files:** `engine/Dockerfile` (includes `confluent-kafka` for `POST /api/v1/ingest/orders`), `engine/main.py`, `engine/config.py`, `engine/migrations/*` (Alembic), `engine/db/{postgres,clickhouse,analytics_repo,models}.py`, `engine/routers/{spikes,rules,approvals,ingest,webhooks,analytics,system,internal}.py`, `infra/postgres/02_cloud_lite_olap.sql`, `serving` profile in `docker-compose.yml`.
* **Verification Gate:** `alembic upgrade head` exits `0`; `curl -sf http://localhost:8000/openapi.json` returns valid OpenAPI 3.1 spec; `GET /api/v1/geo/heatmap` returns all 30 pin codes; `GET /metrics` serves Prometheus metrics; `POST /api/v1/ingest/orders` verifies vendor HMACs (`X-Shopify-Hmac-Sha256` / Petpooja / UrbanPiper) & normalizes payloads; `POST /api/v1/ingest/store-capacity` updates utilization, ETA & `capacity_updated_at_utc`; CRUD lifecycle on `/api/v1/rules` and `/api/v1/approvals/*/decision` enforces `X-API-Key` (or signed callback) and `reset_threshold <= trigger_threshold - 10`; `APP_ENV=production` rejects default dev secrets at startup.
* **Commit:** `api(engine): implement FastAPI serving layer, POS/capacity ingest, approvals and OLTP models [Step 3.4]`

#### Step 3.5: Hysteresis State Machine, Supply Circuit Breaker, Graduated Autonomy & Ad Sandbox `[BENCHMARK]`
* **Files:** `engine/services/{hysteresis.py, adapters.py, dispatcher.py}`, `ad_sandbox/{Dockerfile, main.py}`, `tests/test_hysteresis_and_holdout.py`.
* **Verification Gate:** `pytest tests/test_hysteresis_and_holdout.py -v` passes:
  1. Verifies `IDLE` → `BOOST_ACTIVE` → `COOLDOWN` → `IDLE` without flapping inside deadband and that `BOOST_RESET` preserves the active `sku_theme` in its payload before clearing state.
  2. Verifies **0.00% Control-group leakage** (all 15 Control pins log `SUPPRESSED_CONTROL`, zero webhooks dispatched, zero approvals queued).
  3. Verifies daily IST spend cap logs `SUPPRESSED_BUDGET_CAP`, **Supply/ETA Circuit Breaker** logs `SUPPRESSED_SUPPLY_CONSTRAINED` (resetting active boosts and recommending only `TREATMENT` spillover pins), AND stale OMS telemetry (`> 45 min`) expires cleanly back to derived velocity.
  4. Verifies **Driver-to-SKU routing** (`driver_filter` → `sku_theme` payload), **Graduated Autonomy** (`SHADOW` logs `SHADOW_SIMULATED`; `APPROVAL_REQUIRED` locks `pin_code_state FOR UPDATE`, activates on approve, and suppresses re-queuing on `REJECT`/`EXPIRED`), and Outbox Sweeper 60s lease prevents concurrent mid-retry duplicates.
  5. Verifies `ad_sandbox` rejects tampered HMAC signatures (`401`), maps SKU-themed adsets back to canonical `META:{pin}` / `GOOGLE:{pin}` keys cleanly, and deduplicates replayed `Idempotency-Key` (`200 deduplicated=true`).
* **Benchmark to Log:** Hysteresis + HMAC dispatch p95 latency & Control-group leakage rate (`0.00%`).
* **Commit:** `api(engine): add hysteresis, supply circuit breaker, SKU routing, approvals and Ad Sandbox [Step 3.5]`

---

### STAGE 4 — Streamlit Command Center, E2E Monsoon Demo & Cloud Deployment

#### Step 4.1: Streamlit 1.67.0 Dashboard — Views 1 & 2 (`dashboard/`)
* **Files:** `dashboard/Dockerfile`, `dashboard/app.py`, `dashboard/api_client.py`, `dashboard/views/geo_heatmap.py`, `dashboard/views/rule_builder.py`.
* **Verification Gate:** Open `http://localhost:8501` — Indian Metro Geo-Heatmap renders all 30 pins with SHAP bar drilldown; creating/toggling a rule persists via FastAPI with zero direct DB imports inside `dashboard/`.
* **Commit:** `ui(dashboard): implement Streamlit 1.67 geo-heatmap, SHAP drilldown and rule builder [Step 4.1]`

#### Step 4.2: Streamlit Views 3 & 4 + Unified System Health Banner
* **Files:** `dashboard/views/webhook_audit.py`, `dashboard/views/iroas_analytics.py`, `dashboard/components/health_banner.py`.
* **Verification Gate:** Verify Webhook Audit drawer displays Meta v27.0 / Google Ads v26 payloads + HMAC badges, Ad Sandbox campaign table reflects live mutations, View 4 renders Welch's t-test iROAS lift, and Health Banner reports live Kafka/ClickHouse/Postgres/Iceberg status.
* **Commit:** `ui(dashboard): add webhook audit inspector, iROAS analyzer and health banner [Step 4.2]`

#### Step 4.3: End-to-End Mumbai Monsoon Demo, 3-Laptop LAN Override & Final Benchmarks `[BENCHMARK]`
* **Files:** `scripts/simulate_mumbai_monsoon.py`, `docker-compose.lan.yml`, `tests/test_e2e_monsoon_flow.py`.
* **Verification Gate:** Execute `python scripts/simulate_mumbai_monsoon.py --pin-code 400053 --control-pair 400058 --rain-mm 24.5` and `pytest tests/test_e2e_monsoon_flow.py -v`:
  1. Injects severe rain into Treatment pin `400053` (Andheri West) and Control pin `400058` (Andheri East) (plus optional `--cohort-burst` across Mumbai Treatment vs. Control pins for live Welch's t-test lift `> +15%, p < 0.05`).
  2. Within `< 60s`: spike score crosses `>= 75`, `400053` enters `BOOST_ACTIVE`, signed Meta + Google webhooks mutate `ad_sandbox` budgets, while `400058` logs `SUPPRESSED_CONTROL`.
  3. Capture final peak RAM (`docker stats --no-stream`) for both `core + serving` (`< 6.5 GB`) and E2E `core + streaming + serving` (`< 9.5 GB`), E2E latency, and Geo-Holdout iROAS lift + p-value into `README.md` Section 6.
* **Benchmark to Log:** E2E storm latency, Geo-Holdout iROAS lift + Welch's p-value, Peak RAM footprint (`core + serving` and E2E demo).
* **Commit:** `test(deploy): add Mumbai Monsoon E2E demo harness, 3-node LAN compose and benchmarks [Step 4.3]`

#### Step 4.4: Production Hardening, CI/CD & Cloud Deployment (Path A, B, or C)
* **Files:** `docker-compose.prod.yml`, `infra/caddy/Caddyfile`, `.github/workflows/ci.yml`, `.github/workflows/cloud_lite_refresh.yml`, `scripts/cloud_lite_seed.py`, `render.yaml` (for Path B).
* **Verification Gate:** CI workflow (`ruff` + `pytest` unit/holdout gates + Docker build) is green; public HTTPS URL loads Views 1–4 cleanly; `/internal/*` returns `403` externally; `/api/v1/system/health` returns `healthy`; mutating `/api/v1/rules` rejects missing `X-API-Key` with `401` while authenticated dashboard actions succeed.
* **Commit:** `chore(deploy): add production compose, CI/CD, cloud configs and verify live URL [Step 4.4]`

---

### STAGE 5 — Production Micro-Connector Fleet, Dual Spark Streams & 7-Pillar Command Center

Following completion of Stages 1–4, the ingestion, streaming, scoring, and frontend layers were upgraded to industry-standard isolated container patterns:

1. **11 Isolated Connector Containers (`docker-compose.yml` `streaming` profile):**
   * Replaced monolithic `geosurge-ingestion` with 11 `geosurge-connector-*` services sharing `geosurge-connectors:latest` (`mem_limit: 192m`, `/tmp/connector.healthy` `HEALTHCHECK`).
   * Verify live container health:
     ```bash
     docker compose --profile core --profile streaming up -d
     docker ps --filter "name=geosurge-connector-" --format "table {{.Names}}\t{{.Status}}"
     ```
2. **Dual PySpark 4.1.4 Drivers & Auto-Discovered `signals.*` Lakehouse:**
   * `geosurge-spark-bronze` (`:4040`) runs `stream_kafka_to_bronze.py` (3 core tables + Query 4 `subscribePattern="signals\\..*"` → `geosurge_lake.bronze.signal_events_raw`).
   * `geosurge-spark-hot-olap` (`:4041`) runs `stream_hot_signals_to_clickhouse.py` (5s POS velocity → `hot_orders_minute` + 10s `signals.*` → `live_pillar_signals`).
3. **Dynamic 7-Pillar Scoring API & React Command Center (`:3000`):**
   * `GET /api/v1/assortment/seven-pillar/{pin_code}`, `GET /api/v1/assortment/connectors`, `POST /api/v1/assortment/refresh-live-signals`, `POST /api/v1/assortment/simulate-signal`.
   * Verification commands:
     ```bash
     python3 -m unittest tests/test_signal_connectors.py tests/test_lakehouse_pipeline.py tests/test_seven_pillar_api.py -v
     npx tsx --test src/lib/signalImpactLogic.test.ts src/lib/geosurgeLogic.test.ts
     npm run build && npm run lint
     ```

---

## 6.3 Three-Laptop LAN Cluster Override (`docker-compose.lan.yml`)

Set static LAN IPs in `.env` on all three teammates' laptops (`NODE_A_IP=192.168.1.10`, `NODE_B_IP=192.168.1.11`, `NODE_C_IP=192.168.1.12`):
* **Node A (Data Lakehouse):** Runs `kafka` (dual listeners: `INTERNAL://kafka:9092` + `EXTERNAL://${NODE_A_IP}:29092`), `seaweedfs-s3`, `iceberg-rest` (`POSTGRES_HOST=${NODE_C_IP}`), `spark-runner` (`KAFKA_BOOTSTRAP_SERVERS=kafka:9092`, `CLICKHOUSE_HOST=${NODE_B_IP}`).
* **Node B (OLAP, ML & UI):** Runs `clickhouse`, `airflow-*` (`POSTGRES_HOST=${NODE_C_IP}`, `ICEBERG_REST_URI=http://${NODE_A_IP}:8181`, `S3_ENDPOINT=http://${NODE_A_IP}:8333`, `ENGINE_URL=http://${NODE_C_IP}:8000`), `ingestion` (`KAFKA_BOOTSTRAP_SERVERS=${NODE_A_IP}:29092`, `ENGINE_URL=http://${NODE_C_IP}:8000`), `dashboard` (`API_BASE_URL=http://${NODE_C_IP}:8000`).
* **Node C (Backend & Sandbox):** Runs `postgres`, `engine` (`CLICKHOUSE_HOST=${NODE_B_IP}`, `KAFKA_BOOTSTRAP_SERVERS=${NODE_A_IP}:29092`, `ICEBERG_REST_URI=http://${NODE_A_IP}:8181`, `S3_ENDPOINT=http://${NODE_A_IP}:8333`), `ad-sandbox` (`POSTGRES_HOST=postgres`).

---

## 6.4 Cloud Deployment Blueprints (Paths A, B & Commercial Path C)

### Path A: Single-VM Full Stack (Student Cloud Credits / Low-Cost VPS + Caddy HTTPS)
* **Target:** **Microsoft Azure for Students** (`Standard_B4ms`), GCP (`e2-standard-4`), or Hetzner/DigitalOcean Ubuntu 24.04 VM (`4 vCPU`, `16 GB RAM`, `64 GB SSD`).
* **Setup (`docker-compose.yml` + `docker-compose.prod.yml`):**
  1. Install Docker Engine + Compose v2; configure UFW firewall to expose ONLY `22` (key-only SSH), `80`, and `443` (bind `5432`, `8123`, `9092`, `8000`, `8001`, `8333`, `8181` to `127.0.0.1` or internal Docker network).
  2. Point your domain (e.g., `geosurge.yourdomain.dev`) to the VM IP.
  3. Run `docker compose -f docker-compose.yml -f docker-compose.prod.yml --profile core --profile streaming --profile serving up -d` with `caddy` (`infra/caddy/Caddyfile`):
     * Reverse-proxies `/` → `dashboard:8501` (preserving WebSocket upgrades for Streamlit `/_stcore/stream`).
     * Reverse-proxies `/api/*` + `/docs` + `/openapi.json` → `engine:8000`.
     * Explicitly denies external access to internal/metrics routes (`respond /internal/* 403`, `respond /metrics 403`).
  4. **Memory-Safe Hourly Scheduling on 16 GB VMs:** Instead of keeping Airflow 3's `3 GB` daemons running 24/7 on a single 16 GB VM, schedule a lightweight host `systemd` timer at minute `:05` hourly to invoke the exact containerized runtimes (so `lightgbm`/`shap`/`pyiceberg` run inside the built `dags/Dockerfile` image, not on the bare Ubuntu host):
     * `docker compose -f docker-compose.yml -f docker-compose.prod.yml exec -T spark-runner spark-submit lakehouse/batch_medallion_silver_gold.py --lookback-hours 6`
     * `docker compose -f docker-compose.yml -f docker-compose.prod.yml --profile ml-batch run --rm --no-deps --entrypoint "" airflow-scheduler python -m forecasting.score --horizon-hours 24`
     * `curl -sf -X POST -H "X-Internal-Token: ${INTERNAL_SERVICE_TOKEN}" http://127.0.0.1:8000/internal/evaluate-now`
     Keep the full Airflow 3 stack running 24/7 on `>= 24 GB` hosts or managed Airflow.

### Path B: Zero-Cost Split PaaS ("Cloud-Lite" Mode — `$0/month`, Decision #4 Resolved)
Best for an always-on public portfolio URL with zero VM upkeep:
* **Frontend (`dashboard/`):** Deploy free on **Streamlit Community Cloud** (`dashboard/app.py`) with `API_BASE_URL=https://geosurge-api.onrender.com` and server-side `API_WRITE_KEY` in Streamlit Secrets.
* **Backend + Embedded Sandbox (`engine/`):** Deploy on **Render Free Tier** (`render.yaml`, 512 MB RAM) with `APP_ENV=production`, `DEPLOYMENT_MODE=cloud_lite`, `ANALYTICS_BACKEND=postgres`, `CLOUD_LITE_EMBED_SANDBOX=true`, and optional `READONLY_DEMO_MODE=true`. Because scoring runs externally in GitHub Actions, Render's web container stays under `180 MB` RAM (no LightGBM/SHAP loaded in web memory).
* **Database:** Free-tier **Neon PostgreSQL** running `01_init_oltp.sql` + `02_cloud_lite_olap.sql` (or optional **ClickHouse Cloud Free Tier** with `ANALYTICS_BACKEND=clickhouse`).
* **Scheduled Refresh (`.github/workflows/cloud_lite_refresh.yml`):** GitHub Actions cron runs every 3 hours executing `scripts/cloud_lite_seed.py` — polls real Open-Meteo Weather/AQI for all 30 pin codes, loads the pinned LightGBM `.joblib` artifact (fetched from GitHub Releases or committed Cloud-Lite release asset), upserts fresh 24h scores & SHAP JSON into Neon Postgres, and triggers `POST /internal/evaluate-now`.

### Path C: Commercial Production Scale-Out (Multi-Customer Launch Blueprint)
When transitioning GeoSurge from demo/pilot to paying B2B customers, swap self-hosted single-node containers for managed cloud equivalents using the exact same application code and env contracts:
* **Streaming:** Managed **Redpanda Cloud** or **Confluent Cloud / AWS MSK** (TLS + SASL_SCRAM auth via `KAFKA_SECURITY_PROTOCOL`).
* **Lakehouse & Batch:** **AWS S3 / Cloudflare R2** + **Iceberg REST (AWS Glue / Tabular / Polaris)** + scheduled **Spark on EMR Serverless / Dataproc Serverless** or **Kubernetes Spark Operator**.
* **OLAP & OLTP:** **ClickHouse Cloud** + **AWS RDS / Cloud SQL / Neon Scale PostgreSQL** (automated PITR backups + read replicas).
* **Serving & Workers:** Stateless `engine/` and `dashboard/` containers on **Google Cloud Run / AWS ECS Fargate / Kubernetes** with auto-scaling, **Secret Manager** injection, `WEBHOOK_TARGET_MODE=live`, and **Grafana Cloud** scraping `/metrics`.

---

## 6.5 Canonical Environment Variable Matrix (`.env.example`)

Every deployment target (Local, LAN, Path A, Path B, Path C) consumes this exact variable contract:

| Group | Variable | Local Dev Default | Production Requirement |
| :--- | :--- | :--- | :--- |
| **Runtime Mode** | `APP_ENV` | `development` | `production` (enables fail-fast secret checks) |
| | `DEPLOYMENT_MODE` | `full` | `full` (Path A/C) or `cloud_lite` (Path B) |
| | `ANALYTICS_BACKEND` | `clickhouse` | `clickhouse` or `postgres` (Path B) |
| | `WEBHOOK_TARGET_MODE` | `sandbox` | `sandbox` or `live` |
| | `CLOUD_LITE_EMBED_SANDBOX` | `false` | `true` on single-service Path B |
| | `READONLY_DEMO_MODE` | `false` | Optional `true` for public demos |
| **Security & Auth** | `API_WRITE_KEY` | `dev-write-key-change-me` | Random `>= 32` char secret |
| | `INTERNAL_SERVICE_TOKEN` | `dev-internal-token-change-me` | Random `>= 32` char secret |
| | `WEBHOOK_SECRET` | `dev-hmac-secret-change-me` | Random `>= 32` char secret |
| | `ALLOWED_ORIGINS` | `http://localhost:8501,http://localhost:3000` | Exact HTTPS dashboard origin(s) |
| **PostgreSQL 17** | `POSTGRES_HOST` / `POSTGRES_PORT` | `postgres` / `5432` | Managed host or `postgres` |
| | `POSTGRES_DB` / `POSTGRES_USER` / `POSTGRES_PASSWORD` | `geosurge_oltp` / `geosurge` / `geosurge_dev` | Strong password + `sslmode=require` in cloud |
| **ClickHouse** | `CLICKHOUSE_HOST` / `CLICKHOUSE_PORT` | `clickhouse` / `8123` | Managed host (unused if `ANALYTICS_BACKEND=postgres`) |
| | `CLICKHOUSE_DB` / `CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD` | `geosurge_olap` / `geosurge` / `geosurge_dev` | Strong password + HTTPS (`8443`) in cloud |
| **Kafka & Lakehouse** | `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Broker list (`${NODE_A_IP}:29092` in LAN) |
| | `ICEBERG_REST_URI` | `http://iceberg-rest:8181` | Managed catalog URI or `http://iceberg-rest:8181` |
| | `S3_ENDPOINT` / `AWS_REGION` / `S3_BUCKET` | `http://seaweedfs-s3:8333` / `us-east-1` / `geosurge-warehouse` | Cloud S3/R2 endpoint or SeaweedFS |
| | `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` | `geosurge_admin` / `geosurge_secret_key` | Scoped IAM key or Workload Identity |
| **Services & Ops** | `ENGINE_URL` / `API_BASE_URL` / `AD_SANDBOX_URL` | `http://engine:8000` / `http://engine:8000` / `http://ad-sandbox:8001` | Internal or HTTPS URLs |
| | `ALERT_WEBHOOK_URL` / `APPROVAL_WEBHOOK_URL` | *(empty)* | Optional Slack/Discord/WhatsApp ops alerts & 1-click boost approvals |
| | `SLACK_SIGNING_SECRET` | *(empty)* | Required if using signed Slack 1-click approval callbacks |
| | `SHOPIFY_WEBHOOK_SECRET` / `PETPOOJA_WEBHOOK_SECRET` / `URBANPIPER_WEBHOOK_SECRET` | *(empty)* | Required per enabled live POS webhook vendor |
| **ML & Supply** | `COLD_START_MIN_HISTORY_DAYS` / `SUPPLY_TELEMETRY_TTL_MINUTES` | `14` / `45` | Cold-Start Prior handoff threshold & OMS capacity telemetry expiry |
| **Live Ad APIs** | `META_AD_ACCOUNT_ID` / `META_SYSTEM_USER_TOKEN` | *(empty)* | Required only when `WEBHOOK_TARGET_MODE=live` |
| | `GOOGLE_ADS_CUSTOMER_ID` / `GOOGLE_ADS_DEVELOPER_TOKEN` / `GOOGLE_ADS_REFRESH_TOKEN` | *(empty)* | Required only when `WEBHOOK_TARGET_MODE=live` |

---

## 6.6 CI/CD, Schema Migrations & Backup Runbook

1. **Automated CI Gate (`.github/workflows/ci.yml`):** Runs on every push and PR:
   * `ruff check .` + `ruff format --check .`
   * `pytest tests/test_shared_schemas.py tests/test_forecasting_pipeline.py tests/test_hysteresis_and_holdout.py -v` (blocks merge if Control-group leakage `> 0%` or hysteresis gap fails).
   * Validates Docker image builds for `ingestion`, `engine`, `ad_sandbox`, and `dashboard`.
2. **Zero-Downtime Schema Migrations:** Run `alembic upgrade head` in a pre-deploy step before rolling out new `engine/` containers; keep ClickHouse (`01_init_olap.sql`) and Iceberg (`init_tables.sql`) DDL strictly additive (`IF NOT EXISTS`, `ADD COLUMN IF NOT EXISTS`).
3. **Backup & Disaster Recovery (Path A VM):**
   * **Daily Postgres Snapshot:** Cron `pg_dump -Fc geosurge_oltp` compressed and uploaded to off-box S3/object storage (7-day daily + 4-week weekly retention).
   * **Lakehouse & Model Artifacts:** Sync `seaweedfs_data` / `s3://geosurge-warehouse/models/` to off-box S3/R2 so trained LightGBM models and Iceberg tables survive VM loss; ClickHouse serving tables (`gold_demand_scores`, `hourly_actuals`) are fully reproducible from Iceberg Gold.

