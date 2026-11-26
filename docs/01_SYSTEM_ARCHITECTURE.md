# Document 1: System Architecture & Component Interconnectivity

> **Repository:** `geosurge-demand-ad-engine` (**GeoSurge**)
> **Document Role:** Master system blueprint, Architectural Decision Records (ADRs), component transport contracts, horizontal scaling design, and 16 GB Single-Node / 3-Node LAN topology.

---

## 1.1 Architectural Style: Lakehouse-Lambda Hybrid

GeoSurge blends the **Lambda Architecture** (separating a low-latency Hot Path from a high-accuracy Batch/Lakehouse Path) with the **Medallion Open Lakehouse** pattern (Bronze → Silver → Gold in Apache Iceberg):

* **Hot Path (`< 10s` visibility):** Real-time POS order events stream from Kafka 4.4.0 through PySpark 4.1.4 directly into ClickHouse `hot_orders_minute` so operators see live order velocity immediately during sudden storms.
* **Lakehouse & Forecasting Path (Hourly ACID cycles):** Raw weather, local events, and POS streams land immutably in Iceberg Bronze tables; hourly incremental `MERGE INTO` jobs refine Silver/Gold tables; Airflow 3.4.0 invokes LightGBM counterfactual scoring and writes `0–100` spike scores + SHAP attributions to ClickHouse `gold_demand_scores`.
* **Decision & Activation Path (`< 120ms`):** FastAPI (`engine/`) evaluates ClickHouse scores against PostgreSQL 17 hysteresis rules, enforces Control-group suppression and daily IST spend caps, and dispatches HMAC-SHA256 signed webhooks to `ad_sandbox/`.

---

## 1.2 End-to-End Topology Diagram

```text
                    ┌─────────────────────────────────────────────────────┐
                    │                EXTERNAL & SIMULATED FEEDS           │
                    │  Open-Meteo (Weather+AQI) │ Events/IPL │ POS Orders │
                    └──────────────┬────────────┴─────┬──────┴──────┬─────┘
                                   │ (1 batched HTTP) │             │
                                   ▼                  ▼             ▼
                    ┌─────────────────────────────────────────────────────┐
                    │         INGESTION LAYER (ingestion/, Python)        │
                    │  weather_poller │ events_feeder │ pos_simulator     │
                    └──────────────────────────┬──────────────────────────┘
                                               │ KRaft TCP (:9092)
                                               ▼
                    ┌─────────────────────────────────────────────────────┐
                    │             APACHE KAFKA 4.4.0 (KRaft)              │
                    │  weather.raw.hourly │ events.local.feed │           │
                    │  orders.pos.stream  │ dlq.ingestion.errors          │
                    └───────────┬─────────────────────────────┬───────────┘
                                │ (Hot Path)                  │ (Bronze Path)
                                ▼                             ▼
               ┌─────────────────────────────────┐  ┌──────────────────────────────┐
               │ PySpark 4.1.4 Hot Stream        │  │ PySpark 4.1.4 Bronze Stream  │
               │ stream_hot_actuals_to_clickhouse│  │ stream_kafka_to_bronze       │
               └────────────────┬────────────────┘  └──────────────┬───────────────┘
                                │ HTTP :8123                       │ Iceberg REST :8181
                                │                                  ▼
                                │                   ┌──────────────────────────────┐
                                │                   │ APACHE ICEBERG 1.12.0        │
                                │                   │ over SeaweedFS S3 (:8333)    │
                                │                   │ Bronze ─▶ Silver ─▶ Gold     │
                                │                   └──────────────┬───────────────┘
                                │                                  │ Hourly DAG (Airflow 3.4.0)
                                │                                  ▼
                                │                   ┌──────────────────────────────┐
                                │                   │ FORECASTING (forecasting/)   │
                                │                   │ LightGBM + Counterfactual +  │
                                │                   │ SHAP Driver Breakdown        │
                                │                   └──────────────┬───────────────┘
                                │                                  │ HTTP :8123
                                ▼                                  ▼
               ┌───────────────────────────────────────────────────────────────────┐
               │                 CLICKHOUSE OLAP (geosurge_olap)                   │
               │  hot_orders_minute │ gold_demand_scores │ hourly_actuals_vs_forecast│
               └────────────────────────────────┬──────────────────────────────────┘
                                                │ ClickHouse HTTP (:8123)
                                                ▼
┌──────────────────────────────┐  ┌────────────────────────────────────────────────┐
│ POSTGRESQL 17 (geosurge_oltp)│◀─┼─▶ FASTAPI ENGINE (engine/, :8000)              │
│ ad_rules │ pin_code_state    │  │  • REST API (/api/v1/*)                        │
│ daily_spend_ledger │ logs    │  │  • Hysteresis State Machine (IDLE/BOOST/COOL)  │
│ geo_holdout_assignments      │  │  • Control Group Hard Suppression              │
└──────────────────────────────┘  │  • HMAC-SHA256 Signed Webhook Dispatcher       │
                                  └───────────┬──────────────────────────┬─────────┘
                                              │ REST JSON (:8000)        │ Signed POST (:8001)
                                              ▼                          ▼
                               ┌──────────────────────────┐  ┌─────────────────────┐
                               │ STREAMLIT 1.67 DASHBOARD │  │ AD SANDBOX RECEIVER │
                               │ (dashboard/, :8501)      │  │ (ad_sandbox/, :8001)│
                               │ Heatmap│Rules│Audit│iROAS│  │ Meta v27 │ Google26 │
                               └──────────────────────────┘  └─────────────────────┘
```

---

## 1.3 Architectural Decision Records (ADRs)

### ADR-01: Apache Kafka 4.4.0 in KRaft Mode (No ZooKeeper)
* **Decision:** Run single-broker KRaft (`apache/kafka:4.4.0`) locally with `process.roles=broker,controller`.
* **Trade-off:** Eliminates a separate 1 GB ZooKeeper JVM container while using Kafka's mandatory post-4.0 consensus architecture. Scales horizontally by adding broker nodes in LAN/cloud.

### ADR-02: SeaweedFS S3 Instead of MinIO
* **Decision:** Use **SeaweedFS** (`chrislusf/seaweedfs`) exposing an S3-compatible gateway on `:8333` for the `geosurge-warehouse` Iceberg bucket.
* **Trade-off:** MinIO stopped publishing community Docker images in late 2025 and archived its open-source repository in early 2026. SeaweedFS is Apache 2.0 licensed, lightweight (`< 300 MB` RAM), and speaks standard AWS S3v4 APIs.

### ADR-03: Three-Job PySpark 4.1.4 Split (Avoiding Multi-Stream Watermark Deadlocks)
* **Decision:** Separate PySpark workloads into (1) raw Kafka→Iceberg Bronze streaming, (2) POS Kafka→ClickHouse hot-actuals streaming, and (3) hourly batch `MERGE INTO` Silver/Gold transformation.
* **Trade-off:** Stream-to-stream joins across disparate cadences (5-second POS orders vs. hourly weather vs. daily events) bloat Spark RocksDB state stores and stall watermarks when events are sparse. Splitting keeps 16 GB memory bounded while preserving sub-10s live visibility.

### ADR-04: Dual-Database Separation (ClickHouse OLAP + PostgreSQL 17 OLTP)
* **Decision:** Store analytical time-series in ClickHouse (`geosurge_olap`) and mutable business rules/hysteresis state/webhook audit logs in PostgreSQL 17 (`geosurge_oltp`).
* **Trade-off:** ClickHouse is optimized for append-heavy columnar scans, not row-level transactional `UPDATE` locks on ad-trigger states. PostgreSQL guarantees ACID row locks (`SELECT ... FOR UPDATE`) during hysteresis transitions and daily spend-cap checks.

### ADR-05: Counterfactual LightGBM + SHAP Over Standalone Spark MLlib
* **Decision:** Use Python **LightGBM** with TreeSHAP reading Gold Parquet/Iceberg partitions via PyArrow/PyIceberg, orchestrated by **Airflow 3.4.0**.
* **Trade-off:** Faster training on 30 pin codes × 90 days (~64,800 hourly rows), superior leaf-wise handling of non-linear rain/AQI thresholds, and exact per-pin-code SHAP attribution JSON for business stakeholders.

### ADR-06: Production-Shaped Webhook Adapters + Built-In Ad Sandbox
* **Decision:** Format outbound payloads identically to **Meta Marketing API v27.0** and **Google Ads API v26**, signed with HMAC-SHA256 and sent to our own FastAPI receiver (`ad_sandbox/`).
* **Trade-off:** Avoids Meta/Google business-verification delays and preserves deterministic, offline-reproducible demos while demonstrating real idempotency, retry backoff, and signature verification.

### ADR-07: Streamlit 1.67.0 Primary UI + Optional Phase 2 Next.js Blueprint
* **Decision:** Deliver the full MVP UI in **Streamlit 1.67.0** (`dashboard/`) talking strictly to FastAPI over HTTP; isolate Next.js + TypeScript into `docs/07_OPTIONAL_TYPESCRIPT_SAAS_UI.md`.
* **Trade-off:** Maximizes engineering depth on Big Data & ML within semester time constraints without closing the door on a commercial React SaaS frontend later.

---

## 1.4 Component Interconnectivity Matrix (Frozen Contract)

| Source Component | Target Component | Hostname & Internal Port | Host Port | Protocol / Format | Auth / Contract |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `ingestion/weather_poller` | Open-Meteo APIs | `api.open-meteo.com:443` & `air-quality-api.open-meteo.com:443` | — | HTTPS GET / JSON | Keyless (batched 30 pins = 1 req/poll) |
| `ingestion/*` | `kafka` | `kafka:9092` | `29092` | Kafka Binary / JSON UTF-8 | Partitioned by `pin_code` / `city_id` |
| `ingestion/pos_simulator` | `engine` | `engine:8000` | `8000` | HTTP GET `/internal/active-boosts` | Internal service token header |
| `lakehouse/*` (PySpark) | `kafka` | `kafka:9092` | `29092` | Spark Kafka Source | S3 checkpoints (no Kafka group offset commits) |
| `lakehouse/*` (PySpark) | `iceberg-rest` | `iceberg-rest:8181` | `8181` | Iceberg REST Catalog HTTP | Catalog `geosurge_lake` (`tabulario/iceberg-rest` + Postgres JDBC) |
| `lakehouse/*` & `iceberg-rest` | `seaweedfs-s3` | `seaweedfs-s3:8333` | `8333` | AWS S3v4 API / Parquet | `geosurge_admin` / `geosurge_secret_key` (`-s3.config` JSON, `us-east-1`) |
| `lakehouse/*` & `forecasting/*` | `clickhouse` | `clickhouse:8123` | `8123` / `9000` | ClickHouse HTTP / Native | DB `geosurge_olap`, user `geosurge` |
| `airflow-*` | `postgres` | `postgres:5432` | `5432` | PostgreSQL Wire | DB `airflow_meta` (Airflow 3 `apiserver` + `scheduler` + `dag-processor`) |
| `airflow-*` | `lakehouse` & `forecasting` | DockerOperator / Local Task | — | Airflow 3.4 TaskFlow | Custom `dags/Dockerfile` runs ML locally & invokes `spark-runner` via `DockerOperator` (`/var/run/docker.sock`) |
| `engine` (FastAPI) | `clickhouse` | `clickhouse:8123` | `8123` | HTTP JSONEachRow (`clickhouse-connect`) | Read-only analytical queries |
| `engine` (FastAPI) | `postgres` | `postgres:5432` | `5432` | Asyncpg / SQLAlchemy 2.0 | DB `geosurge_oltp` (ACID locks) |
| `engine` (Dispatcher) | `ad-sandbox` | `ad-sandbox:8001` | `8001` | HTTP POST / Meta & Google JSON | `X-GeoSurge-Signature` + `Idempotency-Key` |
| `ad-sandbox` | `postgres` | `postgres:5432` | `5432` | Asyncpg / SQLAlchemy 2.0 | Persists `sandbox_ad_campaigns` |
| `dashboard` (Streamlit) | `engine` | `engine:8000` | `8000` | HTTP REST / JSON (`httpx`) | Zero direct DB access |

---

## 1.5 Distributed Systems & Horizontal Scaling Mechanics

1. **Kafka Partitioning:** `weather.raw.hourly` and `orders.pos.stream` use **6 partitions keyed by `pin_code`**. This guarantees strict chronological ordering per pin code while allowing up to 6 parallel Spark consumer tasks across machines.
2. **Iceberg Hidden Partitioning:** Bronze and Silver tables partition by `days(event_ts_utc)` and `city_id`. Queries filtering a single city or 7-day window prune >90% of Parquet files via Iceberg manifest metadata before Spark reads a byte.
3. **ClickHouse Sorting Key (`ORDER BY`) & `FINAL` Semantics:** `gold_demand_scores` uses `ReplacingMergeTree(scored_at_utc)` with `ORDER BY (city_id, pin_code, forecast_hour_utc)` so pin-code lookups and city-wide heatmaps execute binary index seeks in `< 20 ms`. All `SELECT` queries against `ReplacingMergeTree` tables (`hot_orders_minute`, `gold_demand_scores`, `hourly_actuals`, `hourly_ad_spend`) MUST use `FINAL` (or `argMax`) to avoid reading stale pre-merge duplicates.
4. **Idempotent Retries & Exactly-Once Semantics:**
   * Spark Bronze & Hot streams persist checkpoints in `s3://geosurge-warehouse/checkpoints/`.
   * Silver & Gold batch jobs use Iceberg `MERGE INTO` keyed on `(pin_code, hour_utc)` so re-running an hour never creates duplicate rows.
   * Outbound ad webhooks use deterministic `UUIDv5(NAMESPACE_DNS, f"{rule_id}:{pin_code}:{hour_bucket_utc}:{action}:{platform}:{state_seq}")` as `Idempotency-Key`, ensuring network retries never double-boost an ad campaign while allowing clean re-triggers after resets.

---

## 1.6 Memory Budget & Topology (16 GB Local vs. 3-Laptop LAN Cluster)

### Single-Node 16 GB Laptop Profile Matrix
All services share bridge network `geosurge-net`. Never run all heavy profiles simultaneously on a single 16 GB laptop during daily coding—compose only the profiles needed for your current task:

| Service | Profile(s) | Hard `mem_limit` | CPU Cap | Role |
| :--- | :--- | :--- | :--- | :--- |
| `kafka` (4.4.0 KRaft) | `core`, `full` | `1200m` | `1.0` | Message broker |
| `seaweedfs-s3` | `core`, `full` | `512m` | `0.5` | S3 object storage (`geosurge-warehouse`; do not publish internal `:8080` volume port to host) |
| `iceberg-rest` | `core`, `full` | `512m` | `0.5` | Iceberg 1.12 REST catalog (`tabulario/iceberg-rest` backed by Postgres `iceberg_meta`) |
| `clickhouse` | `core`, `full` | `1536m` | `1.5` | OLAP serving store (`geosurge_olap`) |
| `postgres` (17) | `core`, `full` | `512m` | `0.5` | OLTP + Airflow + Iceberg catalog metadata |
| `ingestion` | `streaming`, `full` | `512m` | `0.5` | Weather, Events & POS producers |
| `spark-runner` (4.1.4) | `streaming`, `full` | `2560m` | `2.0` | PySpark streaming driver (keep streaming queries in 1 JVM to fit 2.5 GB; run batch separately) |
| `airflow-apiserver` + `scheduler` + `dag-processor` | `ml-batch`, `full` | `3072m` | `2.0` | Airflow 3.4.0 orchestration (`dags/Dockerfile` + `DockerOperator` → `spark-runner`; requires standalone `dag-processor` in 3.x) |
| `engine` (FastAPI) | `serving`, `full` | `512m` | `0.5` | REST API + Hysteresis + Dispatcher |
| `ad-sandbox` | `serving`, `full` | `256m` | `0.25` | Mock Meta/Google Ads receiver |
| `dashboard` (Streamlit) | `serving`, `full` | `512m` | `0.5` | 4-view analytical command center |

* **Backend Developer Mode (`core + serving`):** `~5.5 GB` total container ceiling (leaves `> 10 GB` for OS/IDE).
* **Data Pipeline Mode (`core + streaming`):** `~7.3 GB` total container ceiling.
* **ML & Batch Mode (`core + ml-batch`):** `~7.3 GB` total container ceiling.
* **Full Single-Node Demo (`full`):** `~11.8 GB` max ceiling (feasible on Pop!_OS / Linux 16 GB with browser closed; recommended to use LAN mode for college presentations).

### 3-Laptop LAN Distributed Cluster (48 GB Combined RAM)
For live viva demonstrations, distribute services across your 3 teammates' laptops connected to the same Wi-Fi/Ethernet router using `docker-compose.lan.yml` (static LAN IPs configured in `.env`):

| Machine | Teammate Owner | Assigned Containers | Peak RAM | Exposed LAN Endpoints |
| :--- | :--- | :--- | :--- | :--- |
| **Node A** (`192.168.1.10`) | Data/ML Lead | `kafka` (dual `INTERNAL://kafka:9092` + `EXTERNAL://${NODE_A_IP}:29092`), `seaweedfs-s3`, `iceberg-rest`, `spark-runner` | `~4.8 GB` | `:29092`, `:8333`, `:8181`, `:4040` |
| **Node B** (`192.168.1.11`) | ML/UI Lead | `clickhouse`, `airflow-*` (using `POSTGRES_HOST=${NODE_C_IP}`), `ingestion`, `dashboard` | `~5.6 GB` | `:8123`, `:8080`, `:8501` |
| **Node C** (`192.168.1.12`) | Backend Lead | `postgres` (`geosurge_oltp`, `airflow_meta`, `iceberg_meta`), `engine`, `ad-sandbox` | `~1.3 GB` | `:5432`, `:8000`, `:8001` |
