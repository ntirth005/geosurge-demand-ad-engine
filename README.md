# GeoSurge (`geosurge-demand-ad-engine`)

**Hyper-Local Demand Forecasting and Automated Ad-Trigger Engine Using Real-Time Weather and Event Streams**

[![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)](https://python.org)
[![Apache Kafka 4.4](https://img.shields.io/badge/Kafka-4.4.0_KRaft-231F20?logo=apachekafka)](https://kafka.apache.org)
[![Apache Spark 4.1](https://img.shields.io/badge/PySpark-4.1.4-E25A1C?logo=apachespark)](https://spark.apache.org)
[![Apache Iceberg 1.12](https://img.shields.io/badge/Iceberg-1.12.0-00A4EF)](https://iceberg.apache.org)
[![ClickHouse](https://img.shields.io/badge/ClickHouse-OLAP-FFCC01?logo=clickhouse&logoColor=black)](https://clickhouse.com)
[![Apache Airflow 3.4](https://img.shields.io/badge/Airflow-3.4.0-017CEE?logo=apacheairflow)](https://airflow.apache.org)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115+-009688?logo=fastapi)](https://fastapi.tiangolo.com)
[![Streamlit 1.67](https://img.shields.io/badge/Streamlit-1.67.0-FF4B4B?logo=streamlit)](https://streamlit.io)
[![React + Vite](https://img.shields.io/badge/React_19_+_Vite-Command_Center-61DAFB?logo=react&logoColor=black)](https://react.dev)

---

## 1. Why GeoSurge Exists (Commercial Demand & Problem Statement)

India's quick-commerce and hyper-local delivery sector operates on razor-thin unit economics across thousands of neighborhood dark stores in Bengaluru, Mumbai, and Delhi NCR. Demand in these micro-markets is violently non-stationary:

* A sudden **15 mm/hr monsoon downpour in Andheri West (`400053`)** surges hot-beverage, umbrella, and comfort-food orders by **45–70%** within 30 minutes while **Powai (`400076`)** 10 km away remains dry.
* An **IPL evening match** or **PM2.5 > 300 AQI spike in Gurugram/Delhi NCR** shifts basket composition instantly toward snacks, air-purifier filters, and indoor essentials.
* Static city-wide marketing budgets bleed ad spend in quiet zones while under-capturing high-intent surges in active pin codes—and manual campaign edits by growth analysts arrive hours too late.

**GeoSurge** closes the loop from **raw real-time external telemetry → distributed lakehouse feature engineering → counterfactual ML spike scoring → deterministic, hysteresis-guarded programmatic ad-budget boosts** at the **6-digit Indian pin-code** level.

---

## 2. Engineering Philosophy

GeoSurge is intentionally architected to reflect **production distributed-systems judgment**, not tutorial shortcuts:

1. **Lakehouse + OLAP + OLTP Separation of Concerns:** Immutable historical truth lives in **Apache Iceberg 1.12.0** over **SeaweedFS (S3)**; millisecond dashboard & scoring queries run on **ClickHouse**; transactional ad rules, hysteresis state, and webhook audit trails live in **PostgreSQL 17**.
2. **Counterfactual ML + Zero-POS Cold-Start Readiness:** Predicting total orders confuses a normal Friday 8 PM dinner rush with an external shock. GeoSurge trains **LightGBM** to isolate *exogenous weather/AQI/event lift* above expected baseline seasonality, outputting an interpretable `0–100 Spike Score`, standardized `primary_driver_category` (`RAIN`/`HEAT`/`AQI`/`EVENT`), and **SHAP driver attributions**—and automatically falls back to a deterministic physics prior (`cold_start_prior_v1`) for newly onboarded pins with `< 14` days of POS history (ingested via built-in Shopify, Petpooja, and UrbanPiper webhook adapters).
3. **Control-Systems Discipline, Supply Protection & Graduated Autonomy:** Automated bidding without guardrails causes costly bid flapping or ads during dark-store stockouts. GeoSurge implements a formal **Hysteresis State Machine** (`IDLE` → `BOOST_ACTIVE` → `COOLDOWN`), a **Dark-Store Supply & Rider-ETA Circuit Breaker** (suppressing/resetting boosts when capacity `>= 85%` or ETA `> 35 min`, with `TREATMENT`-only spillover recommendations), **Driver-to-SKU Creative Routing**, **Graduated Autonomy** (`SHADOW` → `APPROVAL_REQUIRED` 1-click Slack/WhatsApp/UI → `AUTONOMOUS`), daily IST spend caps, deterministic UUIDv5 `Idempotency-Key` headers, and **HMAC-SHA256** webhook signatures.
4. **Causal ROI Proof via Geo-Holdout:** Thirty metro pin codes are stratified into **15 Treatment** (automated boosts active) and **15 Control** (hard-suppressed `SUPPRESSED_CONTROL`) cohorts so incremental Return on Ad Spend (**iROAS**) is statistically validated with Welch's t-test.
5. **Real-World Micro-Connector Isolation & Zero-Touch Extensibility:** Rather than packing all scrapers into one brittle container, GeoSurge runs **11 isolated Docker connector containers** (`192 MB` RAM cap, shared base image `geosurge-connectors:latest`, individual Docker `HEALTHCHECK` heartbeats) publishing a canonical **`SignalEnvelope` v1.0** contract to **13 Kafka topics**. Both PySpark streaming drivers subscribe via regex (`subscribePattern="signals\\..*"`), so adding Source #12 requires **zero changes** to Spark, Iceberg, ClickHouse, or the UI.
6. **Honest Big-Tech Parity & Provenance Discipline:** Every live signal carries an explicit provenance tag (`LIVE_WEB`, `CALENDAR_GEO`, `LIVE_DOCKER_ML`, `LIVE_DOCKER_OPS`, or `CAUSAL_SYNTHETIC`). Proprietary dark-store WMS stock, first-party POS orders, and competitor delivery ETAs are honestly tagged as `CAUSAL_SYNTHETIC` unless live merchant webhooks are wired—never misrepresented as public APIs. *(Production scale-out beyond single-node Docker would add Confluent Schema Registry, Debezium CDC, Kubernetes HPA, and Prometheus Alertmanager.)*
7. **16 GB Local-First, Cluster-Ready & Cloud-Deployable Design:** Modular Docker Compose profiles keep solo developer RAM under 10 GB, a 3-laptop LAN override scales across 48 GB, and three cloud paths cover `$0` Cloud-Lite, Single-VM HTTPS, and commercial managed-cloud scale-out.

---

## 3. High-Level Architecture

```text
11 Isolated Connector Containers (geosurge-connectors:latest, 192m cap + HEALTHCHECK)
├─ LIVE_WEB:     weather-poller (7d+2d) │ civic-news (RSS) │ search-trends (Google RSS)
├─ API/CALENDAR: events-feeder │ sports-poller │ traffic-poller │ nearby-pois
└─ OPS/SIM:      pos-simulator │ wms-inventory │ clickstream-sim │ market-pulse
                            │
                            ▼ (Canonical SignalEnvelope v1.0 + Core Events)
                 Apache Kafka 4.4.0 KRaft (13 Topics + DLQ)
                   ├── Core:    weather.raw.hourly, events.local.feed, orders.pos.stream
                   └── Signals: signals.* (9 pillar topics — regex auto-discovered)
                            │
          ┌─────────────────┴──────────────────────┐
          ▼                                        ▼
PySpark 4.1.4 spark-bronze (:4040)       PySpark 4.1.4 spark-hot-olap (:4041)
(stream_kafka_to_bronze.py)              (stream_hot_signals_to_clickhouse.py)
  • 3 core streams + Query 4               • 5s orders.pos.stream -> hot_orders_minute
    subscribePattern="signals\\..*"        • 10s signals.*        -> live_pillar_signals
          │                                        │
          ▼                                        ▼
Apache Iceberg 1.12 (SeaweedFS S3)       ClickHouse OLAP (geosurge_olap)
  • bronze.signal_events_raw               • hot_orders_minute
  • Bronze -> Silver -> Gold               • live_pillar_signals (14d TTL)
          │                                • gold_demand_scores
Airflow 3.4 -> LightGBM + SHAP ────────────────────┘
                                                   │
                                                   ▼
FastAPI Engine (:8000) + Postgres 17 (Hysteresis, 7-Pillar Scoring & Supply Circuit Breaker)
          │                                        │
          ├──▶ React/Vite Command Center (:3000)   └──▶ HMAC-SHA256 Signed Webhooks
          │     [7-Pillar Signal-to-Conclusion]         Ad Sandbox (:8001) [Meta v27 / Google v26]
          └──▶ Streamlit 1.67 Dashboard (:8501)
```

---

## 4. Repository Structure (Option B — Flat Domain-Driven)

```text
geosurge-demand-ad-engine/
├── HANDOFF.md                     # Final architecture handoff & Day-1 kickoff guide
├── README.md                      # Project overview, reading guide, benchmarks & commit policy
├── AGENT.md                       # Living progress ledger, 10 guardrails & 17-step checklist
├── docker-compose.yml             # Modular profiles: core, streaming, ml-batch, serving, full
├── docker-compose.lan.yml         # 3-laptop LAN multi-node distributed cluster override
├── docker-compose.prod.yml        # Production overrides (restart policies, log rotation, Caddy)
├── .github/workflows/             # CI test/lint/build gates + Path B Cloud-Lite refresh cron
├── .env.example                   # Standardized environment variables & secrets template
├── pyproject.toml                 # Shared Python 3.12 dependencies, ruff & pytest config
├── docs/                          # Complete 8-part Engineering Design Suite
│   ├── 01_SYSTEM_ARCHITECTURE.md
│   ├── 02_DATA_PIPELINE_AND_STORAGE.md
│   ├── 03_ML_FORECASTING_ENGINE.md
│   ├── 04_API_AND_TRIGGER_ENGINE.md
│   ├── 05_FRONTEND_AND_OBSERVABILITY.md
│   ├── 06_MILESTONES_AND_DEPLOYMENT.md
│   ├── 07_OPTIONAL_TYPESCRIPT_SAAS_UI.md
│   └── 08_MULTI_SOURCE_SKU_SUBGROUP_DESIGN.md
├── shared/                        # Schemas, SignalEnvelope v1.0, live collectors, 7-pillar runtime & pincodes.json
├── infra/                         # Init scripts: kafka/ (13 topics), iceberg/, clickhouse/, postgres/, caddy/
├── ingestion/                     # 11 isolated connector entrypoints (BaseSignalConnector + connector_main.py)
├── lakehouse/                     # Dual PySpark 4.1.4 drivers (spark-bronze + spark-hot-olap) & Medallion ETL
├── forecasting/                   # 90-day backfill, 30-feature builder, LightGBM, SHAP & scorer
├── dags/                          # Apache Airflow 3.4.0 TaskFlow DAGs
├── engine/                        # FastAPI routers (incl. /assortment/seven-pillar/*), hysteresis & dispatcher
├── ad_sandbox/                    # Mock Meta v27.0 & Google Ads v26 webhook receiver
├── src/                           # React 19 + TypeScript Command Center (SignalImpactWorkspace, StrategicBrief)
├── server.ts                      # Express + Vite dev/prod server (:3000) proxying Python bridge (:3099)
├── dashboard/                     # Streamlit 1.67.0 5-view analytical command center (:8501)
├── scripts/                       # Preview server (preview_server.py), monsoon simulator & benchmarks
└── tests/                         # Python unittest/pytest + TS node:test suites (connectors, lakehouse, 7-pillar)
```

---

## 5. How to Read This Repository (For Teammates & Coding Agents)

Never jump straight into coding from a single file. Follow this strict reading sequence:

1. **`HANDOFF.md` & `AGENT.md` (Mandatory First Read):** Check the **Current Execution Pointer** to see which of the 17 micro-steps is active, review the **10 Architectural Guardrails**, and read the **Solved-Issues Log** so you never repeat a past bug.
2. **`docs/01_SYSTEM_ARCHITECTURE.md`:** Memorize the frozen service hostnames, ports, Docker profiles, and Architectural Decision Records (ADRs).
3. **Your Layer Blueprint:**
   * *Merged Data/ML/UI Squad (Teammates 2 & 3):* Read `docs/02_DATA_PIPELINE_AND_STORAGE.md`, `docs/03_ML_FORECASTING_ENGINE.md`, and `docs/05_FRONTEND_AND_OBSERVABILITY.md`.
   * *Standalone Backend & Trigger Engineer (Teammate 1):* Read `docs/04_API_AND_TRIGGER_ENGINE.md` and the Docker sections of `docs/06_MILESTONES_AND_DEPLOYMENT.md`.
4. **`docs/06_MILESTONES_AND_DEPLOYMENT.md`:** Execute strictly one atomic micro-step (`Step 1.1` → `Step 4.4`) at a time, running its verification gate before moving on.
5. **`docs/07_OPTIONAL_TYPESCRIPT_SAAS_UI.md`:** Only open this *after* Stage 4 (`Step 4.4`) is deployed and verified.

---

## 6. Verified System Benchmarks & Portfolio Scorecard

> **Portfolio Rule (How to Make This Repo Stand Out):** Recruiters and BDA evaluators skip repos that only claim "fast" or "scalable." As you complete every micro-step flagged `[BENCHMARK]` in `docs/06_MILESTONES_AND_DEPLOYMENT.md`, replace `[TBD]` below with **real measured outputs** copied from your terminal logs and link the verification script that produced them.

| Category | Metric | Target SLA | Measured Result | Captured At |
| :--- | :--- | :--- | :--- | :--- |
| **Ingestion** | Open-Meteo batched API efficiency | 1 HTTP call / 30 pin codes (`< 2%` daily quota) | `1 Weather + 1 AQI HTTP call / 30 pins (192 req/day = 1.92% quota, 1,470 rows)` | Step 1.3 |
| **Streaming** | Kafka → Bronze Iceberg end-to-end micro-batch latency (p95) | `< 15 s` on 16 GB laptop | `3.68 s steady-state p95 (median 2.20 s; cold batch-0 18.81 s)` | Step 1.4 |
| **Hot Path** | POS Kafka event → ClickHouse `hot_orders_minute` visibility | `< 10 s` | `9.49 s p95 (median 5.48 s; steady max 6.61 s across BLR/BOM/DEL)` | Step 2.1 |
| **OLAP Query** | ClickHouse 30-pin heatmap aggregation latency (p95) | `< 50 ms` | `12.28 ms p95 (median 9.21 ms, min 7.8 ms, max 25.07 ms; 100 runs)` | Step 2.3 |
| **ML Accuracy** | LightGBM Validation WAPE (90-day time-series split) | `< 12.0%` | `7.10% holdout WAPE, RMSE 18.36 (vs Seasonal Naive 10.30% WAPE, RMSE 28.29)` | Step 3.2 |
| **Spike Recall** | Precision@Top-10% demand surges vs. naive baseline | `> 0.80` (and `+25%` vs baseline) | `0.8241 Precision@Top-10% (+348.9% rel. vs Seasonal Naive 0.1836; raw lift 0.7855 vs 0.1636)` | Step 3.2 |
| **Trigger Engine** | Hysteresis evaluation + HMAC webhook dispatch (p95) | `< 120 ms` *(single-pin)* / `< 1 s` *(30-pin batch)* | `691.24 ms median / 837.32 ms p95 (full 30-pin eval + HMAC dispatch, 20 cycles)` | Step 3.5 |
| **Safety Guardrail** | Control-cohort webhook leakage rate (15 Control pins) | `0.00%` (0 / N events) | `0.00% (0 outbound webhooks / approvals across all 15 Control pins)` | Step 3.5 |
| **End-to-End Demo** | Mumbai Monsoon Storm injection → Ad Sandbox mutation | `< 60 s` | `1.399 s (in-process E2E burst -> 5 BOM boosts + Sandbox mutations)` | Step 4.3 |
| **Commercial Lift** | Geo-Holdout Treatment vs. Control iROAS (Welch's p-value) | `Lift > +15%`, `p < 0.05` | `+53.55% lift, iROAS 141.08x (Welch t = 20.7106, p < 1e-6, BOM 24h cohort burst)` | Step 4.3 |
| **Footprint (Serving)** | Peak RAM in `core + serving` profile on 16 GB host | `< 6.5 GB` | `[Pending docker stats on Docker host]` | Step 3.5 |
| **Footprint (E2E Demo)** | Peak RAM in `core + streaming + serving` E2E flow | `< 9.5 GB` | `[Pending docker stats on Docker host]` | Step 4.3 |

---

## 7. Git Commit Policy & Branching Discipline

### When to Commit
1. **Commit strictly at the end of every verified Micro-Step (`Step 1.1` through `Step 4.4`)** — never accumulate multiple steps in one giant commit.
2. **Never commit broken code** — the step's verification command in `docs/06_MILESTONES_AND_DEPLOYMENT.md` must exit `0` first.
3. **Update `AGENT.md` (and `README.md` if flagged `[BENCHMARK]`) in the SAME commit** as the code for that micro-step so documentation and code never drift.
4. **Never commit secrets, `.env`, Iceberg data volumes, or `.venv/`** — verify `.gitignore` on Step 1.1.

### Conventional Commit Format
```text
<type>(<scope>): <short imperative summary> [Step X.Y]
```
* **Allowed Types:** `feat`, `fix`, `infra`, `data`, `ml`, `api`, `ui`, `test`, `docs`, `chore`, `perf`
* **Allowed Scopes:** `init`, `shared`, `infra`, `ingestion`, `lakehouse`, `forecasting`, `dags`, `engine`, `sandbox`, `dashboard`, `deploy`
* **Branch Strategy:** Teammates branch off `main` using `feat/step-X.Y-short-name` (e.g., `feat/step-3.4-hysteresis-engine`) and squash/merge after verification passes.

---

## 8. Quickstart

### A. Interactive Command Center (Zero-Docker Local Preview)
```bash
# 1. Install frontend dependencies & start Express/Vite Command Center + Python 7-pillar bridge
npm install
npm run dev

# Open http://localhost:3000 — pulls live Open-Meteo (7d+2d), Google News RSS,
# and Google Trends RSS with real-time signal injection & 11-connector fleet inspector.
```

### B. Full Big-Data Lakehouse & 11-Connector Fleet (Docker Compose)
```bash
# 1. Configure local environment
cp .env.example .env

# 2. Start foundational infrastructure (Kafka 13 topics, SeaweedFS, Iceberg REST, ClickHouse, Postgres)
docker compose --profile core up -d

# 3. Start the 11 isolated connector containers + dual PySpark drivers (spark-bronze & spark-hot-olap)
docker compose --profile core --profile streaming up -d

# 4. Verify all 11 connector container healthchecks
docker ps --filter "name=geosurge-connector-" --format "table {{.Names}}\t{{.Status}}"

# 5. Start serving APIs & dashboards
docker compose --profile core --profile serving up -d

# Endpoints:
# React Command Center:  http://localhost:3000
# FastAPI Swagger Docs:  http://localhost:8000/docs
# Ad Sandbox Campaigns:  http://localhost:8001/sandbox/campaigns
# Spark Bronze / Hot UI: http://localhost:4040  |  http://localhost:4041
# Streamlit Dashboard:   http://localhost:8501
```
