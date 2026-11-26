# AGENT.md — GeoSurge Execution Ledger & Operating Protocol

> **CRITICAL:** Every human teammate and AI coding agent MUST read this file at the start of every session and update it at the end of every verified micro-step **before committing**.

---

## 1. Current Execution Pointer

* **Active Stage:** `Stage 1 — Infrastructure, Shared Contracts & Streaming Ingestion`
* **Next Micro-Step to Execute:** `Step 1.1 — Repository Bootstrap, Shared Schemas & 30 Indian Metro Pin Codes`
* **Last Completed Step:** `Step 0.0 — Design Documentation Finalized (Docs 01–07 + README + AGENT + HANDOFF)`
* **Active Blockers:** `None`
* **Target Deployment Mode:** `Local Single-Node (16 GB Docker Profiles)`

---

## 2. The 10 Hard Architectural Guardrails (Do Not Violate)

1. **Frozen Option B Layout:** Never invent parallel folders like `backend_api/`, `spark_jobs/`, or `ml_engine/`. Use strictly: `shared/`, `infra/`, `ingestion/`, `lakehouse/`, `forecasting/`, `dags/`, `engine/`, `ad_sandbox/`, `dashboard/`, `scripts/`, `tests/`.
2. **UTC Storage, IST Features:** Every Kafka timestamp, Iceberg column, ClickHouse timestamp, and PostgreSQL column MUST be stored in **UTC**. Convert explicitly to `Asia/Kolkata` (`UTC+05:30`) ONLY inside feature engineering, daily spend-cap resets, and UI display.
3. **No Multi-Stream Spark Watermark Stalls:** Never perform a streaming stream-to-stream join between `weather.raw.hourly`, `events.local.feed`, and `orders.pos.stream`. Follow Doc 2's 3-job split (`stream_kafka_to_bronze.py`, `stream_hot_actuals_to_clickhouse.py`, `batch_medallion_silver_gold.py`).
4. **Batched Open-Meteo Quota Discipline:** Poll all 30 pin codes in **1 batched HTTP request** using comma-separated `latitude` and `longitude` arrays. Never issue 30 sequential HTTP calls per poll cycle.
5. **No MinIO:** Use **SeaweedFS S3** (`http://seaweedfs-s3:8333`, bucket `geosurge-warehouse`). Never reintroduce archived MinIO images.
6. **Strict Iceberg + Spark Version Alignment:** Pin `apache/spark:4.1.4-java17` with `org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0` and `org.apache.iceberg:iceberg-aws-bundle:1.12.0` together. Never mismatch Spark/Scala/Iceberg versions.
7. **Zero Data-Leakage in ML:** Split train/validation chronologically (never random `train_test_split`). Compute counterfactual baseline demand with weather shocks zeroed out (`precip=0`, `temp_anomaly=0`, `aqi_baseline`, `event_impact=0`).
8. **Hard Control-Group Isolation:** Pin codes marked `cohort = 'CONTROL'` in `geo_holdout_assignments` MUST evaluate to `SUPPRESSED_CONTROL` in `engine/` and NEVER dispatch an outbound webhook to `ad_sandbox/`.
9. **Decoupled Streamlit UI:** `dashboard/` MUST ONLY call `engine/` REST endpoints (`http://engine:8000/api/v1/...`). Never import `clickhouse-connect`, `psycopg`, `pyspark`, or `lightgbm` inside `dashboard/`.
10. **16 GB RAM Budget Compliance:** Every service in `docker-compose.yml` MUST carry an explicit `mem_limit` and belong to a profile (`core`, `streaming`, `ml-batch`, `serving`, `full`).

---

## 3. Mandatory 6-Step Execution Loop (Per Micro-Step)

1. **Read Context:** Check `Current Execution Pointer` above and open the matching micro-step in `docs/06_MILESTONES_AND_DEPLOYMENT.md` plus its detailed spec (`docs/02`–`05`).
2. **Implement Scope Only:** Create or edit ONLY the files listed for the active micro-step. Keep functions typed, modular, and clean.
3. **Run Verification Gate:** Execute the exact verification command listed in `docs/06_MILESTONES_AND_DEPLOYMENT.md`. Do not proceed if exit code != `0`.
4. **Capture Benchmarks:** If the step is marked `[BENCHMARK]`, record the real measured metric in both Section 6 of `README.md` and Section 6 of this file.
5. **Update `AGENT.md`:** Check off the step in Section 4, advance `Current Execution Pointer`, and append an entry to Section 5 (Session & Solved-Issues Log) detailing what was built and any bug solved.
6. **Commit Atomically:** Stage code + updated `AGENT.md` (+ `README.md` if benchmarked) and commit using the Conventional Commit message specified in Doc 6.

---

## 4. Master 17-Step Micro-Checklist

### Stage 1 — Infrastructure, Shared Contracts & Streaming Ingestion
- [ ] **Step 1.1** — Repository bootstrap, `pyproject.toml`, `.gitignore`, `.env.example`, `shared/pincodes.json` (30 pins), `shared/schemas.py`
- [ ] **Step 1.2** — `docker-compose.yml` (`core` profile: Kafka 4.4.0 KRaft, SeaweedFS S3, Iceberg REST, ClickHouse, Postgres 17) + init scripts
- [ ] **Step 1.3** — `ingestion/` producers (Open-Meteo batched poller, Local Events feeder, Causal POS Simulator + DLQ) `[BENCHMARK]`
- [ ] **Step 1.4** — `lakehouse/stream_kafka_to_bronze.py` (PySpark 4.1.4 → Iceberg 1.12.0 Bronze tables) `[BENCHMARK]`

### Stage 2 — Medallion Lakehouse ETL & ClickHouse OLAP Serving
- [ ] **Step 2.1** — `lakehouse/stream_hot_actuals_to_clickhouse.py` (POS Kafka → ClickHouse `hot_orders_minute`) `[BENCHMARK]`
- [ ] **Step 2.2** — `lakehouse/batch_medallion_silver_gold.py` (Incremental `MERGE INTO` Bronze → Silver → Gold Iceberg tables)
- [ ] **Step 2.3** — ClickHouse OLAP views, Gold sync verification & sub-50ms query benchmark `[BENCHMARK]`
- [ ] **Step 2.4** — Stage 2 integration tests (`tests/test_lakehouse_contracts.py`) & Iceberg snapshot verification

### Stage 3 — Counterfactual ML Engine, Airflow 3.4, FastAPI & Ad-Trigger Engine
- [ ] **Step 3.1** — 90-day Open-Meteo archive backfill + causal historical POS dataset generator (`forecasting/backfill.py`)
- [ ] **Step 3.2** — 33-feature builder + Counterfactual LightGBM training, WAPE/Precision@K evaluation & SHAP (`forecasting/train.py`, `forecasting/score.py`) `[BENCHMARK]`
- [ ] **Step 3.3** — Apache Airflow 3.4.0 Docker profile (`ml-batch`) + TaskFlow DAGs (`dags/dag_hourly_medallion_and_score.py`, `dags/dag_weekly_retrain_and_compact.py`)
- [ ] **Step 3.4** — PostgreSQL 17 OLTP schema + FastAPI Core REST API (`engine/`) + OpenAPI Swagger contract
- [ ] **Step 3.5** — Hysteresis Rule Engine, Control-Group Guardrail, HMAC-SHA256 Webhook Dispatcher & `ad_sandbox/` Receiver `[BENCHMARK]`

### Stage 4 — Streamlit Command Center, E2E Monsoon Demo & Cloud Deployment
- [ ] **Step 4.1** — Streamlit 1.67.0 Command Center (`dashboard/`): Views 1 & 2 (Metro Geo-Heatmap + SHAP + Hysteresis Rule Builder)
- [ ] **Step 4.2** — Streamlit Views 3 & 4 (Webhook/HMAC Audit, Ad Sandbox Inspector, Welch's t-test iROAS Analyzer) + Unified `/api/v1/system/health`
- [ ] **Step 4.3** — End-to-End Mumbai Monsoon Storm script (`scripts/simulate_mumbai_monsoon.py`), 3-Laptop LAN verification (`docker-compose.lan.yml`) & full benchmark capture `[BENCHMARK]`
- [ ] **Step 4.4** — Cloud Deployment (Path A Student VM + Caddy HTTPS **or** Path B $0 Split PaaS Cloud-Lite) + Live Portfolio Smoke Test

*(Optional Phase 2 — Only after Step 4.4 is live: implement `dashboard_nextjs/` per `docs/07_OPTIONAL_TYPESCRIPT_SAAS_UI.md`.)*

---

## 5. Session & Solved-Issues Log

| Date (IST) | Step | Owner / Agent | Summary of Work Completed | Problems Encountered & Exact Fix |
| :--- | :--- | :--- | :--- | :--- |
| 2026-11-25 | Step 0.0 | Architect | Finalized GeoSurge (`geosurge-demand-ad-engine`) 10-file design suite with Option B folders and verified Nov 2026 versions (Kafka 4.4.0, Spark 4.1.4, Iceberg 1.12.0, Airflow 3.4.0, Streamlit 1.67.0). | Replaced archived MinIO with SeaweedFS S3; eliminated Spark multi-stream watermark deadlocks via 3-job Medallion split. |

---

## 6. Verified Benchmark Ledger

*(Append raw command + measured output here whenever a `[BENCHMARK]` step completes, then copy the headline figure into `README.md` Section 6.)*

```text
# Example format:
# [Step 2.3 | 2026-11-28] ClickHouse 30-pin heatmap p95 = 18.4 ms (100 runs via scripts/bench_clickhouse.py)
```
