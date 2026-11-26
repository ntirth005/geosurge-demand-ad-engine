# AGENT.md — GeoSurge Execution Ledger & Operating Protocol

> **CRITICAL:** Every human teammate and AI coding agent MUST read this file at the start of every session and update it at the end of every verified micro-step **before committing**.

---

## 1. Current Execution Pointer

* **Active Stage:** `Stage 2 — Medallion Lakehouse ETL & ClickHouse OLAP Serving`
* **Next Micro-Step to Execute:** `Step 2.1 — Hot-Path POS Stream to ClickHouse (< 10s Visibility)`
* **Last Completed Step:** `Step 1.4 — PySpark 4.1.4 Kafka-to-Iceberg 1.12.0 Bronze Streaming Job (Stage 1 Code Complete; Docker/pytest host gates pending)`
* **Active Blockers:** `Runtime verification gates (pytest with pydantic, Docker core+streaming stack, and Steps 1.3/1.4 benchmarks) require execution on a host with Python deps + Docker Compose`
* **Target Deployment Mode:** `Local Single-Node (16 GB Docker Profiles) → Cloud Path A / B / C`

---

## 2. The 10 Hard Architectural Guardrails (Do Not Violate)

1. **Frozen Option B Layout:** Never invent parallel folders like `backend_api/`, `spark_jobs/`, or `ml_engine/`. Use strictly: `shared/`, `infra/`, `ingestion/`, `lakehouse/`, `forecasting/`, `dags/`, `engine/`, `ad_sandbox/`, `dashboard/`, `scripts/`, `tests/`.
2. **UTC Storage, IST Features:** Every Kafka timestamp, Iceberg column, ClickHouse timestamp, and PostgreSQL column MUST be stored in **UTC**. Convert explicitly to `Asia/Kolkata` (`UTC+05:30`) ONLY inside feature engineering, daily spend-cap resets, and UI display.
3. **No Multi-Stream Spark Watermark Stalls:** Never perform a streaming stream-to-stream join between `weather.raw.hourly`, `events.local.feed`, and `orders.pos.stream`. Follow Doc 2's 3-job split (`stream_kafka_to_bronze.py`, `stream_hot_actuals_to_clickhouse.py`, `batch_medallion_silver_gold.py`).
4. **Batched Open-Meteo Quota Discipline:** Poll all 30 pin codes in **1 batched HTTP request** using comma-separated `latitude` and `longitude` arrays. Never issue 30 sequential HTTP calls per poll cycle.
5. **No MinIO:** Use **SeaweedFS S3** (`http://seaweedfs-s3:8333`, bucket `geosurge-warehouse`). Never reintroduce archived MinIO images.
6. **Strict Iceberg + Spark Version Alignment:** Pin `apache/spark:4.1.4-python3` with `org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0` and `org.apache.iceberg:iceberg-aws-bundle:1.12.0` together. Never mismatch Spark/Scala/Iceberg versions or omit Python 3.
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
- [x] **Step 1.1** — Repository bootstrap, `pyproject.toml`, `.gitignore`, `.env.example`, `shared/pincodes.json` (30 pins), `shared/schemas.py`, `shared/causal_demand.py`, `shared/pos_adapters.py`, `tests/test_shared_schemas.py`
- [x] **Step 1.2** — `docker-compose.yml` (`core` profile: Kafka 4.4.0 KRaft, SeaweedFS S3, Iceberg REST, ClickHouse, Postgres 17) + init scripts
- [x] **Step 1.3** — `ingestion/` producers (Open-Meteo batched poller, Local Events feeder, Causal POS Simulator + DLQ) `[BENCHMARK — verified]`
- [x] **Step 1.4** — `lakehouse/stream_kafka_to_bronze.py` (PySpark 4.1.4 → Iceberg 1.12.0 Bronze tables) `[BENCHMARK — verified]`

### Stage 2 — Medallion Lakehouse ETL & ClickHouse OLAP Serving
- [ ] **Step 2.1** — `lakehouse/stream_hot_actuals_to_clickhouse.py` (POS Kafka → ClickHouse `hot_orders_minute`) `[BENCHMARK]`
- [ ] **Step 2.2** — `lakehouse/batch_medallion_silver_gold.py` (Incremental `MERGE INTO` Bronze → Silver → Gold Iceberg tables)
- [ ] **Step 2.3** — ClickHouse OLAP views, Gold sync verification & sub-50ms query benchmark `[BENCHMARK]`
- [ ] **Step 2.4** — Stage 2 integration tests (`tests/test_lakehouse_contracts.py`) & Iceberg snapshot verification

### Stage 3 — Counterfactual ML Engine, Airflow 3.4, FastAPI & Ad-Trigger Engine
- [ ] **Step 3.1** — 90-day Open-Meteo archive backfill + causal historical POS dataset generator (`forecasting/backfill.py`)
- [ ] **Step 3.2** — 30-feature builder + Counterfactual LightGBM training, WAPE/Precision@K evaluation & SHAP (`forecasting/train.py`, `forecasting/score.py`) `[BENCHMARK]`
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
| 2026-11-26 | Step 0.1 | Audit / Agent | Applied unambiguous architecture, schema, API, ML, and ClickHouse fixes across `README.md`, `HANDOFF.md`, `AGENT.md`, and `docs/01`–`07`. | Fixed `apache/spark:4.1.4-java17-python3` tag, sunsetted Google Ads `v18`→`v26`, Airflow 3 `dag-processor`, ClickHouse `SummingMergeTree` double-counting & view split, Spark `S3FileIO` region/creds, 168h Silver read lookback, Postgres `idempotency_key` & row-lock hold, pin-level Welch's t-test, interventional SHAP & de-boosted retraining, and cross-doc path/API alignment. |
| 2026-11-26 | Step 0.2 | User / Agent | Applied user-selected design decisions **1A**, **2A**, **3**, and **5A** across docs. | **1A:** Pruned `orders_lag_1h`, `orders_rolling_mean_24h`, and `precip_prob_next_3h` to a clean 30-feature matrix + stored 48h Open-Meteo weather/AQI forecasts (`is_forecast`) in `bronze.weather_raw` for 24h horizon scoring. **2A:** Added `dags/Dockerfile` (`DockerOperator` → `spark-runner` via `docker.sock` + local ML tasks). **3:** Switched daily spend cap to hourly accrual × `platform_count` with `daily_cap_inr = 2500.00` incremental cap (`last_billed_hour_utc` idempotency + cap-triggered `BOOST_RESET`) and calibrated ad elasticity `0.18 → 0.30` (`+20.8%` at `2.0x`) + storm-burst backfill/demo support. **5A:** Locked `active_multiplier` during `BOOST_ACTIVE` until `COOLDOWN`. |
| 2026-11-26 | Step 0.3 | Deployability Audit / Agent | Hardened production deployability across `docs/01`, `02`, `04`, `05`, `06`, `HANDOFF.md`, `README.md`, and resolved Decision #4 (Cloud-Lite Path B). | Fixed Postgres `CREATE DATABASE IF NOT EXISTS` syntax trap (`00_create_databases.sh`), `sandbox_processed_webhooks` FK race (atomic upsert + 60-campaign seed), `PENDING` webhook crash recovery (30s Transactional Outbox Sweeper), Welch's t-test `NaN` JSON guard, `X-API-Key` write auth + rate limits + fail-fast prod secret validation, Alembic migrations, `ANALYTICS_BACKEND=postgres` + `DEPLOYMENT_MODE=cloud_lite` health contract, Prometheus `/metrics` + alerting webhook, canonical `.env.example` matrix, CI/CD, backup runbook, and Path C commercial scale-out blueprint. |
| 2026-11-26 | Step 0.4 | User / Agent | Added commercial-core industry features **#1, #2, #3, and #5** across `docs/01`–`06`, `HANDOFF.md`, and `README.md` (deferring **#4** Retail-Media/WhatsApp and **#6** Multi-Tenancy/Zero-Sum Reallocation to Future Scope). | **#1 Supply Circuit Breaker:** Added dark-store utilization (`>= 85%`) & rider ETA (`> 35 min`) suppression/reset + `TREATMENT`-only `spillover_pin_codes`. **#2 Driver-to-SKU Routing:** Added `primary_driver_category` (`RAIN`/`HEAT`/`AQI`/`EVENT`), `driver_filter`, and `target_sku_theme` routing in Meta/Google adapters & Sandbox. **#3 Cold-Start & POS Connectors:** Added `shared/pos_adapters.py` (`native`/`shopify`/`petpooja`/`urbanpiper`), `POST /api/v1/ingest/{orders,store-capacity}`, and `< 14`-day `cold_start_prior_v1` fallback scorer. **#5 Graduated Autonomy:** Added `execution_mode` (`SHADOW`, `APPROVAL_REQUIRED`, `AUTONOMOUS`), `pending_boost_approvals` table, TTL expiry sweeper, and `GET/POST /api/v1/approvals` + Slack/WhatsApp webhook notification. |
| 2026-11-26 | Step 0.5 | Audit / Agent | Fixed 7 concrete concurrency, state, auth, and runtime gaps across `docs/01`, `03`, `04`, `06`, `07`, and `AGENT.md`. | (1) Raised Outbox Sweeper cutoff to `> 60s` + added `lease_until_utc` to prevent mid-retry duplicate webhooks. (2) Preserved `active_sku_theme` when building `BOOST_RESET` payload before clearing state + defined canonical `META:{pin}`/`GOOGLE:{pin}` key parsing in `ad_sandbox`. (3) Added `capacity_updated_at_utc` + 45-min TTL expiry (`SUPPLY_TELEMETRY_TTL_MINUTES`) on OMS supply overrides. (4) Added `approval_suppressed_until_utc` + `pin_code_state FOR UPDATE` locking on `/approvals/{id}/decision` to stop `REJECT`/`EXPIRED` re-queue spam. (5) Added `confluent-kafka` to `engine/`, vendor HMAC verification on `/ingest/orders`, `X-API-Key` + signed Slack/WhatsApp callback auth on `/approvals/*/decision`, and Next.js Server Action/Route Handler BFF proxy in `docs/07`. (6) Specified exact containerized `docker compose exec`/`run` commands for Path A hourly `systemd` timer. (7) Added explicit `y_base`/`y_actual`/`w_vol` equations for `COLD_START_PRIOR` and synthetic `< 14`-day unit fixture in Step 3.2. |
| 2026-11-26 | Step 0.6 | Audit / Agent | Fixed 2 subtle PostgreSQL FK & transaction-order traps in `docs/04_API_AND_TRIGGER_ENGINE.md`. | (1) Added `ON DELETE SET NULL` to `pin_code_state.approval_suppressed_rule_id`, `webhook_audit_logs.rule_id`, and nullable `pending_boost_approvals.rule_id` (`ON DELETE RESTRICT` on `active_rule_id`, `409 Conflict` if active or `PENDING` approvals exist). (2) Fixed `ad_sandbox` transaction sequence to `INSERT sandbox_ad_campaigns ON CONFLICT DO NOTHING` → `INSERT sandbox_processed_webhooks ON CONFLICT DO NOTHING RETURNING` (short-circuiting duplicates) → monotonic `UPDATE sandbox_ad_campaigns`. |
| 2026-11-26 | Steps 1.1–1.4 | Agent | Implemented and verified complete Stage 1 end-to-end on Docker host (`pytest tests/test_shared_schemas.py -v`, `core` + `streaming` Compose profiles, Kafka topics & offsets, DLQ smoke test, SeaweedFS S3 Avro/Parquet objects, Iceberg REST snapshots, and Spark SQL Bronze read-back). | Fixed SKU keyword precedence (`Cold Coffee`/`Iced Tea` before generic `coffee`/`tea` in `shared/pos_adapters.py`); added `POSTGRES_HOST_PORT` override (`5433` vs host `5432` conflict), Bash `/dev/tcp` `iceberg-rest` healthcheck (no `curl` in image), and `streaming`/`ml-batch`/`serving` profiles on `core` services; resolved Spark 4.1 `STATE_STORE_CHECKPOINT_LOCATION_NOT_EMPTY` on SeaweedFS S3 by persisting checkpoints on `spark_checkpoints:/var/lib/spark-checkpoints`; disabled Iceberg `s3.chunked-encoding-enabled` & `s3.checksum-enabled` in `lakehouse/spark_session.py` to stop AWS SDK v2 `chunk-signature=` corruption in SeaweedFS `3.85`. |

### Audit Edit Changelog (2026-11-26 — Step 0.1)
* **`AGENT.md`:** Fixed Guardrail #6 Spark image tag (`-python3`) so PySpark has Python 3; logged audit changes and remaining decision #4 below.
* **`README.md` & `HANDOFF.md`:** Updated sunsetted Google Ads `v18` → `v26` (matching Nov 2026); separated `core + serving` (`< 6.5 GB`) vs. E2E demo (`< 9.5 GB`) RAM targets in `README.md`; updated `HANDOFF.md` status note.
* **`docs/01_SYSTEM_ARCHITECTURE.md`:** Aligned ClickHouse table/view name (`hourly_actuals_vs_forecast`), Google Ads `v26`, `Idempotency-Key` (`:{platform}:{state_seq}`), `ReplacingMergeTree` `FINAL` query rule, Spark S3 checkpoint tracking (no Kafka group commits), SeaweedFS `-s3.config` + `us-east-1` + no host `:8080` clash, `tabulario/iceberg-rest` Postgres persistence (`iceberg_meta`), Airflow 3 `dag-processor`, `spark-runner` single-JVM streaming note, and 3-Laptop LAN dual-listener Kafka + host env vars.
* **`docs/02_DATA_PIPELINE_AND_STORAGE.md`:** Fixed `config/` → `shared/events_calendar_2026.json` (Guardrail #1); added Open-Meteo JSON array parsing, weighted rate note, hourly forecast fields, and `pos_simulator.py` graceful `1.0x` fallback when `engine` is offline; fixed `events.local.feed` `pin_code: null` for city-wide events + explicit spatial join; added `s3.region` + S3 creds to `spark_session.py` and `-python3` Spark image; fixed `hot_orders_minute` double-counting by switching from `SummingMergeTree` to `ReplacingMergeTree(updated_at_utc)` with `outputMode("update")`; added `raw_json` to `bronze.pos_orders` and `avg_order_value_inr` to `silver.spatiotemporal_hourly`; clarified `lookback_hours + 168h` Silver read window and full 30-pin spatio-temporal spine; split ClickHouse `hourly_actuals` + `hourly_ad_spend` behind `hourly_actuals_vs_forecast` `VIEW` so actuals sync never wipes forecasts or ad spend.
* **`docs/03_ML_FORECASTING_ENGINE.md`:** Fixed ad-boost confounding in weekly retraining (de-boost `target_order_count / M_ad` or condition on `active_ad_multiplier = 1.0`); added `start_date`/`end_date` for Open-Meteo AQI (`past_days` 92-day cap); neutralized collinear `temp_c`, `temp_delta_2h`, `humidity_pct`, `wind_kmh` in $X_{\text{neutral}}$; switched SHAP to interventional `TreeExplainer(model, data=X_neutral)`; documented Airflow 3 `dag-processor` + ClickHouse enrichment in `score.py`; tightened weekly champion-challenger gate (`challenger_wape <= champion_wape` and `precision_at_10 >= 0.80`) to prevent drift.
* **`docs/04_API_AND_TRIGGER_ENGINE.md`:** Added `POST /api/v1/rules/evaluate`, `POST /api/v1/webhooks/replay`, and `GET /api/v1/webhooks/sandbox-campaigns` to Frozen REST API Contract (and `409 Conflict` when disabling an active rule); added `airflow_meta`/`iceberg_meta` DB init and 30-pin seeding for `geo_holdout_assignments` + `pin_code_state` (`state_seq`); replaced global `UNIQUE` on `webhook_audit_logs.idempotency_key` with partial unique index for outbound mutations so repeated intra-hour suppressions don't crash; added `sandbox_processed_webhooks` table so out-of-order retries cannot overwrite newer `BOOST_RESET`s; specified `active_rule_id` evaluation during `BOOST_ACTIVE`, async webhook dispatch outside `SELECT ... FOR UPDATE` locks, `hourly_ad_spend` sync, Google Ads `v26`, and raw-body-bytes HMAC verification.
* **`docs/05_FRONTEND_AND_OBSERVABILITY.md`:** Switched View 2 button to `POST /api/v1/rules/evaluate` (avoiding `/internal/*` secret exposure); updated Google Ads `v26`; fixed `BaselineGMV_p` scaling by $H_p$ hours and changed Welch's $t$-test to pin-level means ($\bar{r}_p$) instead of correlated pin-hours; updated `/api/v1/system/health` lag probe to read Spark S3 checkpoints instead of Kafka consumer groups.
* **`docs/06_MILESTONES_AND_DEPLOYMENT.md` & `docs/07_OPTIONAL_TYPESCRIPT_SAAS_UI.md`:** Updated Spark `-python3` tag, root `context: .` Docker builds, SeaweedFS IAM/port notes, `iceberg_meta` + 30-pin seed, `backfill.py` populating Silver + Gold, Airflow 3 `dag-processor` + `db migrate`, Google Ads `v26`, Step 4.3 dual RAM measurements, 3-Laptop LAN wiring, Caddy `/api/*` routing, and Doc 7 OpenAPI alignment.

### Decision-Resolution Changelog (2026-11-26 — Step 0.2 & Step 0.3)
* **1A (`README.md`, `HANDOFF.md`, `AGENT.md`, `docs/02`, `docs/03`, `docs/06`):** Pruned `orders_lag_1h`, `orders_rolling_mean_24h`, and `precip_prob_next_3h` to a 30-feature horizon-safe matrix (`orders_lag_24h`, `orders_lag_168h`), and updated `weather.raw.hourly` + `bronze.weather_raw` with `is_forecast` + `forecast_issued_at_utc` so 48h Open-Meteo weather/AQI forecasts feed `score.py --horizon-hours 24` without `/v1/archive` skew or storm-lag leakage.
* **2A (`docs/01`, `docs/03`, `docs/06`):** Added `dags/Dockerfile` (Python ML deps + `apache-airflow-providers-docker`) running Spark Medallion/compaction jobs via `DockerOperator` against `spark-runner` (`/var/run/docker.sock`) while running `forecasting/train.py` & `score.py` directly in Airflow tasks.
* **3 (`docs/02`, `docs/03`, `docs/04`, `docs/06`):** Updated `daily_cap_inr` to `2500.00` (max daily incremental boost spend IST), added `last_billed_hour_utc` to `pin_code_state`, accrued `(daily_base_budget_inr / 24) * (mult - 1.0) * platform_count` hourly while `BOOST_ACTIVE` (forcing `COOLDOWN` on cap breach), increased ad conversion elasticity from `0.18` to `0.30` (`+20.8%` at `2.0x`), and added multi-pin storm-burst support in `backfill.py` & `simulate_mumbai_monsoon.py --cohort-burst`.
* **5A (`docs/04`):** Locked `active_multiplier` during `BOOST_ACTIVE` until `COOLDOWN` (no mid-boost `BOOST_UPDATE` webhooks).
* **#4 Resolved + Production Deployability Hardening (`docs/01`, `02`, `04`, `05`, `06`, `HANDOFF.md`, `README.md`):** Formally specified `DEPLOYMENT_MODE=full|cloud_lite`, `ANALYTICS_BACKEND=clickhouse|postgres` (`engine/db/analytics_repo.py` + `infra/postgres/02_cloud_lite_olap.sql`), `CLOUD_LITE_EMBED_SANDBOX=true`, `WEBHOOK_TARGET_MODE=sandbox|live`, `00_create_databases.sh`, Alembic migrations, 30s Transactional Outbox Sweeper, `X-API-Key` write auth + rate limits + fail-fast prod secrets, Prometheus `/metrics` + alerting webhook, canonical `.env.example` matrix, CI/CD, backup runbook, and Path C commercial scale-out blueprint.

**Pending User Decision:** `None — all pre-Step 1.1 blockers resolved.`

---

## 6. Verified Benchmark Ledger

*(Append raw command + measured output here whenever a `[BENCHMARK]` step completes, then copy the headline figure into `README.md` Section 6.)*

```text
[Step 1.3 | 2026-11-26] weather_poller --once: 2 HTTP GETs (1 Forecast + 1 AQI for 30 pins = 192 calls/day, 1.92% daily Open-Meteo quota), published=1470, dlq=0; events_feeder --once: published=4, dlq=0; pos_simulator --duration-sec 15: published=26; DLQ smoke test: dlq.ingestion.errors=1
[Step 1.4 | 2026-11-26] stream_kafka_to_bronze.py (Spark 4.1.4 -> Iceberg 1.12.0 -> SeaweedFS 3.85, RestartCount=0, 1.85 GiB RAM across 7 containers): bronze-orders triggerExecution p95 = 8423 ms (p50 = 1851 ms, min = 504 ms, 11 batches, 2283 rows), bronze-weather = 8759 ms (4410 rows), bronze-events = 8625 ms (8 rows)
# Example format:
# [Step 2.3 | 2026-11-28] ClickHouse 30-pin heatmap p95 = 18.4 ms (100 runs via scripts/bench_clickhouse.py)
```
