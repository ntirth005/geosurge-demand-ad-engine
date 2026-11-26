# GeoSurge (`geosurge-demand-ad-engine`) — Final Architecture & Implementation Handoff

> **Project Title:** Hyper-Local Demand Forecasting and Automated Ad-Trigger Engine Using Real-Time Weather and Event Streams
> **Brand / Repository Slug:** **GeoSurge** (`geosurge-demand-ad-engine`)
> **Domain:** Indian Metro Quick-Commerce & Food Delivery (30 Pin Codes across Bengaluru, Mumbai, and Delhi NCR)
> **Status:** Design Phase Complete — Ready for **Stage 1, Step 1.1** Implementation
> **Target Audience:** 3-Person Engineering Team & AI Coding Agents

---

## 1. Executive Summary of What Is Locked In

All core architectural contracts, schemas, ports, protocols, hysteresis state machines, REST specifications, and Docker Compose profiles are **cross-verified** across the 10 documentation files in this bundle (only Decision #4 Cloud-Lite Path B remains open in `AGENT.md` Section 5).

Every service name, port, Kafka topic, Iceberg table, ClickHouse column, PostgreSQL table, REST endpoint, HMAC header, and directory path is aligned across every document.

### Finalized Decisions Ledger
| Decision Area | Locked Choice | Rationale |
| :--- | :--- | :--- |
| **Repo & Layout** | `geosurge-demand-ad-engine` (**Option B** flat domain-driven folders) | Clean Python imports, zero deep monorepo nesting, recruiter-friendly naming. |
| **Local Hardware Target** | 16 GB RAM per laptop (3 teammates) + LAN Multi-Node Cluster override | Modular Docker Compose profiles keep solo RAM usage `< 10 GB`; LAN mode scales to 48 GB combined for live demos. |
| **Streaming & Lakehouse** | Apache Kafka 4.4.0 (KRaft), PySpark 4.1.4, Apache Iceberg 1.12.0, SeaweedFS (S3) | Modern 2026 Lakehouse stack; avoids deprecated ZooKeeper and archived MinIO. |
| **OLAP & OLTP Separation** | ClickHouse (`geosurge_olap`) + PostgreSQL 17 (`geosurge_oltp` & `airflow_meta`) | Millisecond columnar analytical queries separated cleanly from ACID rule/webhook state. |
| **Forecasting & Orchestration** | LightGBM + SHAP + Apache Airflow 3.4.0 (TaskFlow API) | Interpretable tabular GBDT with counterfactual spike scoring (`0–100`) and industry-standard orchestration. |
| **Ad-Tech Activation** | FastAPI Hysteresis Engine + Meta v27.0 / Google Ads v26 Adapters + Built-In Sandbox | Production-shaped HMAC-signed, idempotent webhooks with zero external ad-account approval blockers. |
| **Primary UI / Optional UI** | Streamlit 1.67.0 (`dashboard/`) for MVP; Next.js 16 + TypeScript (`dashboard_nextjs/`) in Doc 7 | Delivers a complete Python+SQL MVP within schedule while preserving an enterprise SaaS upgrade path. |
| **Cloud Deployment** | Dual Blueprint: **Path A** (Student Credits Linux VM + Caddy HTTPS) & **Path B** ($0 Split PaaS Cloud-Lite) | Team chooses at Stage 4 based on available student credits vs. zero-cost uptime preference. |

---

## 2. How to Start Immediately (Day 1 Playbook)

### For Human Teammates
1. **Unzip this package** and initialize your Git repository inside `geosurge-demand-ad-engine/`:
   ```bash
   git init
   git branch -M main
   git add .
   git commit -m "docs(init): add finalized GeoSurge architecture and milestone suite"
   ```
2. **Read in this exact order:**
   1. `README.md` (vision, benchmarks playbook, Git commit rules)
   2. `AGENT.md` (execution loop, 10 hard guardrails, 17-step micro-checklist)
   3. `docs/01_SYSTEM_ARCHITECTURE.md` (ports, ADRs, Docker profiles, LAN topology)
   4. Your owned layer spec (`docs/02`–`05`)
   5. `docs/06_MILESTONES_AND_DEPLOYMENT.md` (exact instructions for `Step 1.1` → `Step 4.4`)
3. **Team Boundary & Frozen Contracts:**
   - **Teammate 1 (Standalone Backend & Ad-Trigger Engineer):** Owns `engine/`, `ad_sandbox/`, `infra/postgres/`, and root `docker-compose.yml` integration (`docs/04_API_AND_TRIGGER_ENGINE.md`).
   - **Teammates 2 & 3 (Merged Data, ML & UI Squad):** Own `ingestion/`, `lakehouse/`, `forecasting/`, `dags/`, `dashboard/`, and `infra/clickhouse/` (`docs/02`, `docs/03`, `docs/05`).
   - **Only 2 Cross-Team Integration Contracts:**
     1. ClickHouse table `geosurge_olap.gold_demand_scores` (Merged Squad writes → Backend reads).
     2. FastAPI OpenAPI spec on `http://engine:8000/openapi.json` (Backend serves → Streamlit UI & POS Simulator consume).

### For AI Coding Agents (Cursor / Claude Code / Windsurf / Copilot / Gemini)
Paste the following kickoff prompt when starting any coding session:

```text
Read HANDOFF.md, AGENT.md, README.md, and docs/01_SYSTEM_ARCHITECTURE.md first.
Check the "Current Execution Pointer" in AGENT.md.
Read only the specific section of docs/02..06 relevant to the current micro-step.
Implement ONLY the current micro-step cleanly, adhere strictly to all 10 Architectural Guardrails in AGENT.md, run the exact verification gate, update AGENT.md (progress, solved issues, benchmarks) and README.md (if marked [BENCHMARK]), and output the exact Conventional Commit message before stopping or asking to continue.
```

---

## 3. Complete Bundle Manifest

| File | Purpose |
| :--- | :--- |
| `HANDOFF.md` | This executive handoff note & Day-1 kickoff guide |
| `README.md` | Portfolio-grade repository front page, reading guide, benchmark scorecard & commit policy |
| `AGENT.md` | Living progress tracker, 10 guardrails, 17-step checklist & solved-issues log |
| `docs/01_SYSTEM_ARCHITECTURE.md` | Topology, 7 ADRs, interconnectivity matrix, scaling & 16 GB / 3-Node LAN setup |
| `docs/02_DATA_PIPELINE_AND_STORAGE.md` | Open-Meteo batching, Kafka 4.4.0 topics, PySpark 4.1.4 3-job split, Iceberg 1.12.0 & ClickHouse |
| `docs/03_ML_FORECASTING_ENGINE.md` | Causal POS math, 30 features, counterfactual LightGBM, spike calibration, SHAP & Airflow 3.4.0 |
| `docs/04_API_AND_TRIGGER_ENGINE.md` | FastAPI contracts, PostgreSQL 17 DDL, hysteresis state machine, HMAC webhooks & Ad Sandbox |
| `docs/05_FRONTEND_AND_OBSERVABILITY.md` | Streamlit 1.67.0 4-view UI, geo-holdout Welch's t-test iROAS & unified health observability |
| `docs/06_MILESTONES_AND_DEPLOYMENT.md` | Option B file tree, Docker profiles, 17 atomic micro-steps, Mumbai Monsoon E2E demo & Cloud paths |
| `docs/07_OPTIONAL_TYPESCRIPT_SAAS_UI.md` | Optional post-MVP Next.js 16 + TypeScript + `openapi-typescript` SaaS frontend upgrade |

*(Note: Doc 4 & Doc 6 reference Meta v27.0 and Google Ads v26 — updated from sunsetted v18.)*

---

## 4. Non-Negotiable Quality Checks Before Demo Day

1. **Zero Stale Benchmarks:** Replace every `[TBD]` metric in `README.md` Section 6 with real measured numbers captured during Steps 1.4, 2.3, 3.2, 3.5, and 4.3.
2. **Zero Control-Group Leakage:** Verify via automated test (`tests/test_hysteresis_and_holdout.py`) that all 15 Control pin codes ALWAYS log `SUPPRESSED_CONTROL` and NEVER fire an outbound webhook.
3. **One-Command Demo Readiness:** Verify `scripts/simulate_mumbai_monsoon.py` triggers end-to-end ingestion → spike scoring → hysteresis `BOOST_ACTIVE` → signed HMAC webhook → Ad Sandbox campaign mutation → live Streamlit UI update in `< 60 seconds`.
4. **Clean Git History:** Every micro-step (`1.1` through `4.4`) must land as its own clean, verified Conventional Commit.

Good luck building **GeoSurge** — execute step by step, measure real numbers, and let the engineering speak for itself.
