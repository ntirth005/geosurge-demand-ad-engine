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
│   ├── pincodes.json                 # 30 Indian metro pin codes (15 Treatment / 15 Control)
│   ├── events_calendar_2026.json     # Indian festivals & IPL match windows
│   ├── schemas.py                    # Frozen Pydantic v2 event & API models
│   └── causal_demand.py              # Single source of truth for POS causal physics
├── infra/
│   ├── kafka/init_topics.sh          # Creates 4 KRaft topics idempotently
│   ├── seaweedfs/init_bucket.sh      # Creates s3://geosurge-warehouse (+ s3_config.json IAM)
│   ├── iceberg/init_tables.sql       # Bronze / Silver / Gold Iceberg 1.12.0 DDL
│   ├── clickhouse/01_init_olap.sql   # ClickHouse geosurge_olap tables & view
│   ├── postgres/01_init_oltp.sql     # Postgres 17 geosurge_oltp, airflow_meta & iceberg_meta + 30-pin seed
│   └── caddy/Caddyfile               # Auto-HTTPS reverse proxy for Cloud Path A
├── ingestion/
│   ├── Dockerfile
│   ├── weather_poller.py             # Batched Open-Meteo Weather + AQI (1 call / 30 pins)
│   ├── events_feeder.py              # Local events & IPL stream producer
│   └── pos_simulator.py              # Closed-loop causal POS stream generator
├── lakehouse/
│   ├── Dockerfile                    # apache/spark:4.1.4-java17-python3 + Iceberg 1.12.0 jars cached (build context: .)
│   ├── spark_session.py              # Shared Iceberg REST + SeaweedFS SparkSession builder
│   ├── stream_kafka_to_bronze.py     # Job 1: Continuous Kafka -> Bronze Iceberg
│   ├── stream_hot_actuals_to_clickhouse.py  # Job 2: POS Kafka -> ClickHouse (< 10s)
│   └── batch_medallion_silver_gold.py       # Job 3: Hourly MERGE INTO Silver & Gold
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
│   ├── db/{postgres.py, clickhouse.py, models.py}
│   ├── routers/{spikes.py, rules.py, webhooks.py, analytics.py, system.py, internal.py}
│   └── services/{hysteresis.py, adapters.py, dispatcher.py}
├── ad_sandbox/
│   ├── Dockerfile
│   └── main.py                       # Meta v27.0 & Google Ads v26 HMAC receiver
├── dashboard/
│   ├── Dockerfile
│   ├── app.py
│   ├── api_client.py
│   ├── components/health_banner.py
│   └── views/{geo_heatmap.py, rule_builder.py, webhook_audit.py, iroas_analytics.py}
├── scripts/
│   ├── simulate_mumbai_monsoon.py    # One-command E2E monsoon storm demo & chaos harness
│   ├── bench_clickhouse.py           # Measures p95 OLAP heatmap latency
│   └── cloud_lite_seed.py            # Seeds realistic 7-day data for $0 PaaS Cloud-Lite mode
└── tests/
    ├── test_shared_schemas.py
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
* **Files:** `.gitignore`, `.env.example`, `pyproject.toml`, `shared/pincodes.json`, `shared/events_calendar_2026.json`, `shared/schemas.py`, `shared/causal_demand.py`, `tests/test_shared_schemas.py`.
* **Verification Gate:** `pytest tests/test_shared_schemas.py -v` (asserts 30 unique pin codes, exact 15/15 Treatment/Control balance, 10 pins per city, valid Pydantic validation).
* **Commit:** `feat(shared): bootstrap repo, 30 metro pin codes, schemas and causal demand model [Step 1.1]`

#### Step 1.2: Core Infrastructure Stack (`docker-compose.yml` `core` Profile)
* **Files:** `docker-compose.yml` (`kafka` 4.4.0 KRaft, `seaweedfs-s3` with `-s3.config` and without host `:8080`, `iceberg-rest` `tabulario/iceberg-rest` backed by Postgres, `clickhouse`, `postgres` 17 — all with explicit `mem_limit` caps from Doc 1 and root build `context: .` for services needing `shared/`), `infra/kafka/init_topics.sh`, `infra/seaweedfs/init_bucket.sh`, `infra/clickhouse/01_init_olap.sql`, `infra/postgres/01_init_oltp.sql`.
* **Verification Gate:** `docker compose --profile core up -d` followed by healthy status on all 5 services, 4 Kafka topics listed, `geosurge-warehouse` bucket reachable, ClickHouse `geosurge_olap` tables & view created, Postgres `geosurge_oltp` (with 30 seeded pins) + `airflow_meta` + `iceberg_meta` initialized.
* **Commit:** `infra(core): add docker-compose core profile and kafka/s3/olap/oltp init scripts [Step 1.2]`

#### Step 1.3: Live Ingestion Connectors (`ingestion/`) `[BENCHMARK]`
* **Files:** `ingestion/Dockerfile`, `ingestion/weather_poller.py`, `ingestion/events_feeder.py`, `ingestion/pos_simulator.py`.
* **Verification Gate:** Run pollers for 60 seconds; verify all 30 pin codes fetched in **1 batched Open-Meteo Weather call + 1 AQI call**, messages appear in `weather.raw.hourly`, `events.local.feed`, and `orders.pos.stream`, and malformed test record routes to `dlq.ingestion.errors`.
* **Benchmark to Log:** Open-Meteo batched HTTP call count & daily quota % (`README.md` Section 6).
* **Commit:** `feat(ingestion): add batched Open-Meteo poller, events feeder and causal POS simulator [Step 1.3]`

#### Step 1.4: PySpark 4.1.4 Streaming to Iceberg 1.12.0 Bronze Tables `[BENCHMARK]`
* **Files:** `lakehouse/Dockerfile` (extends `apache/spark:4.1.4-java17-python3`, pre-caches `iceberg-spark-runtime-4.1_2.13:1.12.0` + `iceberg-aws-bundle:1.12.0`), `infra/iceberg/init_tables.sql`, `lakehouse/spark_session.py`, `lakehouse/stream_kafka_to_bronze.py` + `streaming` profile in `docker-compose.yml`.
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
* **Verification Gate:** Run `python -m forecasting.train` then `python -m forecasting.score --horizon-hours 24` then `pytest tests/test_forecasting_pipeline.py -v`. Assert holdout WAPE `< 12.0%`, Precision@Top-10% `> 0.80` (beating seasonal naive baseline), valid `top_drivers_json` SHAP output, and `720` scored rows (30 pins × 24h) synced to ClickHouse `gold_demand_scores`.
* **Benchmark to Log:** Holdout WAPE, RMSE, Precision@Top-10% vs. Seasonal Naive Baseline.
* **Commit:** `ml(forecasting): implement 30-feature counterfactual LightGBM trainer and SHAP scorer [Step 3.2]`

#### Step 3.3: Apache Airflow 3.4.0 Orchestration (`ml-batch` Profile & TaskFlow DAGs)
* **Files:** `dags/Dockerfile`, `dags/dag_hourly_medallion_and_score.py`, `dags/dag_weekly_retrain_and_compact.py`, `ml-batch` profile in `docker-compose.yml` (custom Airflow 3.4.0 image, `airflow-apiserver` + `airflow-scheduler` + `airflow-dag-processor` + `airflow db migrate` init + `/var/run/docker.sock` for `DockerOperator` → `spark-runner`, `3072m` total cap).
* **Verification Gate:** `docker compose --profile core --profile ml-batch up -d`; verify both DAGs parse with zero import errors in Airflow 3.4 UI (`:8080`) and trigger a successful manual run of `dag_hourly_medallion_and_score`.
* **Commit:** `feat(dags): add Airflow 3.4.0 hourly medallion-scoring and weekly retrain-compact DAGs [Step 3.3]`

#### Step 3.4: FastAPI Core REST API & PostgreSQL 17 OLTP Layer (`engine/`)
* **Files:** `engine/Dockerfile`, `engine/main.py`, `engine/config.py`, `engine/db/*`, `engine/routers/{spikes,rules,webhooks,analytics,system,internal}.py`, `serving` profile in `docker-compose.yml`.
* **Verification Gate:** `curl -sf http://localhost:8000/openapi.json` returns valid OpenAPI 3.1 spec; `GET /api/v1/geo/heatmap` returns all 30 pin codes; CRUD lifecycle on `/api/v1/rules` enforces `reset_threshold <= trigger_threshold - 10`.
* **Commit:** `api(engine): implement FastAPI serving layer, Postgres 17 OLTP models and REST contracts [Step 3.4]`

#### Step 3.5: Hysteresis State Machine, HMAC Webhook Dispatcher & Ad Sandbox `[BENCHMARK]`
* **Files:** `engine/services/{hysteresis.py, adapters.py, dispatcher.py}`, `ad_sandbox/{Dockerfile, main.py}`, `tests/test_hysteresis_and_holdout.py`.
* **Verification Gate:** `pytest tests/test_hysteresis_and_holdout.py -v` passes:
  1. Verifies `IDLE` → `BOOST_ACTIVE` → `COOLDOWN` → `IDLE` without flapping inside deadband.
  2. Verifies **0.00% Control-group leakage** (all 15 Control pins log `SUPPRESSED_CONTROL`, zero webhooks dispatched).
  3. Verifies daily IST spend cap logs `SUPPRESSED_BUDGET_CAP`.
  4. Verifies `ad_sandbox` rejects tampered HMAC signatures (`401`) and deduplicates replayed `Idempotency-Key` (`200 deduplicated=true`).
* **Benchmark to Log:** Hysteresis + HMAC dispatch p95 latency & Control-group leakage rate (`0.00%`).
* **Commit:** `api(engine): add hysteresis state machine, HMAC webhook dispatcher and Ad Sandbox [Step 3.5]`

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

#### Step 4.4: Cloud Portfolio Deployment (Path A or Path B)
* **Files:** `infra/caddy/Caddyfile`, `scripts/cloud_lite_seed.py`, `render.yaml` (for Path B).
* **Verification Gate:** Public HTTPS portfolio URL loads View 1–4 cleanly, `/api/v1/system/health` returns `healthy`, and interactive rule creation + demo simulation works from an incognito browser.
* **Commit:** `chore(deploy): add cloud deployment configs and verify live portfolio URL [Step 4.4]`

---

## 6.3 Three-Laptop LAN Cluster Override (`docker-compose.lan.yml`)

Set static LAN IPs in `.env` on all three teammates' laptops (`NODE_A_IP=192.168.1.10`, `NODE_B_IP=192.168.1.11`, `NODE_C_IP=192.168.1.12`):
* **Node A (Data Lakehouse):** Runs `kafka` (dual listeners: `INTERNAL://kafka:9092` + `EXTERNAL://${NODE_A_IP}:29092`), `seaweedfs-s3`, `iceberg-rest` (`POSTGRES_HOST=${NODE_C_IP}`), `spark-runner` (`KAFKA_BOOTSTRAP_SERVERS=kafka:9092`, `CLICKHOUSE_HOST=${NODE_B_IP}`).
* **Node B (OLAP, ML & UI):** Runs `clickhouse`, `airflow-*` (`POSTGRES_HOST=${NODE_C_IP}`, `ICEBERG_REST_URI=http://${NODE_A_IP}:8181`, `S3_ENDPOINT=http://${NODE_A_IP}:8333`, `ENGINE_URL=http://${NODE_C_IP}:8000`), `ingestion` (`KAFKA_BOOTSTRAP_SERVERS=${NODE_A_IP}:29092`, `ENGINE_URL=http://${NODE_C_IP}:8000`), `dashboard` (`API_BASE_URL=http://${NODE_C_IP}:8000`).
* **Node C (Backend & Sandbox):** Runs `postgres`, `engine` (`CLICKHOUSE_HOST=${NODE_B_IP}`, `KAFKA_BOOTSTRAP_SERVERS=${NODE_A_IP}:29092`, `ICEBERG_REST_URI=http://${NODE_A_IP}:8181`, `S3_ENDPOINT=http://${NODE_A_IP}:8333`), `ad-sandbox` (`POSTGRES_HOST=postgres`).

---

## 6.4 Dual Cloud Deployment Blueprints (Decide at Step 4.4)

### Path A: Student Cloud Credits Linux VM (Full Container Stack + Caddy HTTPS)
* **Target:** **Microsoft Azure for Students** ($100/yr credit, no credit card via GitHub Student Pack) or GCP/AWS Student Credits — provision an Ubuntu 24.04 VM (`Standard_B4ms` or `e2-standard-4`: 4 vCPU, 16 GB RAM, 64 GB SSD).
* **Setup:**
  1. Install Docker Engine + Compose v2; open firewall ports `80` and `443` only (keep `5432`, `8123`, `9092` private on localhost).
  2. Point a free/student subdomain (e.g., `geosurge.yourdomain.dev` via Namecheap GitHub Student Pack) to the VM IP.
  3. Run `docker compose --profile core --profile streaming --profile serving up -d` + `caddy` container using `infra/caddy/Caddyfile` to reverse-proxy `/` → `dashboard:8501` and `/api/*` + `/docs` → `engine:8000` with automatic Let's Encrypt TLS (keeping `/internal/*` unexposed externally; View 2 triggers `POST /api/v1/rules/evaluate`).
  4. Run `airflow` via cron/on-demand container (`docker compose run --rm`) every hour to save 3 GB RAM 24/7.

### Path B: Zero-Cost Split PaaS ("Cloud-Lite" Portfolio Mode — `$0/month`)
Best when you want an always-available public portfolio link without spending credits:
* **Frontend (`dashboard/`):** Deploy free on **Streamlit Community Cloud** pointing directly to `dashboard/app.py` with `API_BASE_URL=https://geosurge-api.onrender.com`.
* **Backend + Sandbox (`engine/` + `ad_sandbox/`):** Deploy on **Render Free Tier** (Web Service, 750 free hours/month; mount `ad_sandbox` sub-app under `/sandbox` via `CLOUD_LITE_EMBED_SANDBOX=true` so both share 1 free service).
* **Databases:** Free-tier **Neon PostgreSQL** (`geosurge_oltp`) + **ClickHouse Cloud Free Tier** (or embedded DuckDB/Postgres analytical view adapter enabled via `ANALYTICS_BACKEND=postgres` in Cloud-Lite mode).
* **Scheduled Refresh:** Run a free **GitHub Actions** cron workflow every 3 hours executing `scripts/cloud_lite_seed.py` (polls real Open-Meteo API for the 30 pin codes, runs the trained LightGBM `.joblib` artifact, updates scores, and triggers `/internal/evaluate-now`), while keeping full Kafka + PySpark + Iceberg + Airflow live for local/LAN viva demos.
