# Document 3: Predictive ML & Counterfactual Spike-Scoring Engine

> **Repository:** `geosurge-demand-ad-engine` (**GeoSurge**)
> **Owned By:** Merged Data, ML & UI Squad (Teammates 2 & 3)
> **Build Stage:** Stage 3 (Steps 3.1–3.3)

---

## 3.1 Causal Synthetic POS Demand Model (`shared/causal_demand.py`)

Because live private dark-store POS logs are proprietary, GeoSurge pairs **100% real Open-Meteo historical & live weather/AQI data** with a **physically grounded causal POS generator**. Both `forecasting/backfill.py` (90-day training set = `30 pins × 90 days × 24 hours = 64,800 rows`) and `ingestion/pos_simulator.py` (live stream) call the exact same `compute_expected_orders()` function so train/serve distributions match without drift.

### Causal Equation (Per Pin Code $p$, Hour $t$ in IST)
$$\lambda_{p,t} = B_p \cdot S_{\text{hour}}(h_{\text{IST}}) \cdot S_{\text{dow}}(d_{\text{IST}}) \cdot M_{\text{rain}} \cdot M_{\text{heat}} \cdot M_{\text{aqi}} \cdot M_{\text{event}} \cdot M_{\text{ad}}$$

Where:
* **$B_p$:** Pin-code baseline hourly orders from `shared/pincodes.json` (range `85–210`).
* **$S_{\text{hour}}(h_{\text{IST}})$:** Bimodal Indian quick-commerce curve — morning breakfast bump (`08:00–10:00`: `1.15x`), lunch peak (`12:00–14:00`: `1.35x`), evening snack/dinner surge (`19:00–22:00`: `1.65x`), late-night trough (`02:00–05:00`: `0.22x`).
* **$S_{\text{dow}}(d_{\text{IST}})$:** Friday–Sunday weekend lift (`1.18x–1.25x`).
* **Non-Linear Rain Surge ($M_{\text{rain}}$):**
  $$M_{\text{rain}} = 1 + 0.55 \cdot \left(1 - e^{-\max(0, \text{precip\_mm} - 1.5)/8.0}\right) \cdot (1 + 0.25 \cdot \mathbb{I}[\text{meal\_peak}])$$
  *(Heavy rain of `18 mm/hr` during dinner yields a `+60%` surge; light drizzle `< 1.5 mm` has negligible effect.)*
* **Heatwave Surge ($M_{\text{heat}}$):**
  $$M_{\text{heat}} = 1 + 0.032 \cdot \max(0, \text{apparent\_temp\_c} - 36.0) \cdot \mathbb{I}[11 \le h_{\text{IST}} \le 17]$$
  *(Drives afternoon cold beverage/ice-cream orders in Delhi/Mumbai summers.)*
* **Severe AQI Stay-Indoor Surge ($M_{\text{aqi}}$):**
  $$M_{\text{aqi}} = 1 + 0.22 \cdot \text{clip}\left(\frac{\text{us\_aqi} - 180}{150}, 0, 1\right)$$
* **Local Event / IPL Surge ($M_{\text{event}}$):**
  $$M_{\text{event}} = 1 + 0.42 \cdot \text{event\_intensity}$$
* **Ad-Boost Elasticity ($M_{\text{ad}}$):**
  $$M_{\text{ad}} = 1 + 0.30 \cdot \ln(\max(1.0, \text{active\_ad\_multiplier}))$$
* **Stochastic Realization:** Actual hourly orders are sampled from a Negative Binomial / overdispersed Poisson around $\lambda_{p,t}$ ($\sigma \approx 0.08 \lambda_{p,t}$) so the dataset contains realistic micro-market noise.

---

## 3.2 Complete 30-Feature Specification (`forecasting/features.py`)

Every training and inference row consumes the exact 30 columns stored in `geosurge_lake.gold.hourly_demand_features`:

| Feature Group | Count | Exact Column Names | Engineering Notes |
| :--- | :---: | :--- | :--- |
| **Spatial & Static** | 3 | `pin_code` (cat), `city_id` (cat), `baseline_hourly_orders` | LightGBM native categorical handling |
| **IST Cyclical Time** | 8 | `ist_hour`, `ist_dow`, `hour_sin`, `hour_cos`, `dow_sin`, `dow_cos`, `is_weekend`, `is_meal_peak` | Computed strictly via `ZoneInfo("Asia/Kolkata")` |
| **Precipitation** | 5 | `precip_mm`, `precip_rolling_3h`, `precip_rolling_6h`, `precip_delta_1h`, `is_heavy_rain` | `is_heavy_rain = 1` if `precip_mm >= 7.5` |
| **Thermal & Wind** | 6 | `temp_c`, `apparent_temp_c`, `temp_delta_2h`, `temp_anomaly_city_c`, `humidity_pct`, `wind_kmh` | `temp_anomaly_city_c` = pin temp minus 7d city rolling mean |
| **Air Quality** | 3 | `pm25_ugm3`, `us_aqi`, `is_severe_aqi` | `is_severe_aqi = 1` if `us_aqi >= 200` |
| **Local Events** | 3 | `event_intensity`, `is_cricket_window`, `is_festival_day` | Joined from `bronze.events_raw` |
| **Horizon-Safe Lags** | 2 | `orders_lag_24h`, `orders_lag_168h` | Strictly shifted (`t-24`, `t-168`); available for full 24h scoring horizon without storm-lag leakage |

*(Note: `orders_rolling_std_24h` is persisted in Gold for anomaly diagnostics. Short-term `orders_lag_1h`, `orders_rolling_mean_24h`, and `precip_prob_next_3h` are intentionally excluded so 24h horizon scoring has zero missing future lags, zero train-serve `/v1/archive` skew, and zero storm-lag inflation in $X_{\text{neutral}}$. To prevent ad-boost confounding when retraining on live `TREATMENT` data, `train.py` de-boosts the training target via `organic_orders = target_order_count / M_ad(avg_active_multiplier)`—or conditions on `active_ad_multiplier` during training and fixes `active_ad_multiplier = 1.0` for both $\hat{y}_{\text{actual}}$ and $\hat{y}_{\text{base}}$ during organic scoring.)*

---

## 3.3 Counterfactual LightGBM Architecture (`forecasting/train.py`)

### Training & Temporal Validation Split (Guardrail #7)
* **Data Window:** 90 days of real Open-Meteo weather/AQI (`archive-api.open-meteo.com/v1/archive` & `air-quality-api.open-meteo.com` using explicit `start_date`/`end_date` since `past_days` caps at 92 days) + causal POS orders across 30 pin codes (`64,800` rows), respecting Open-Meteo's weighted rate limits.
* **Chronological Split:**
  * **Train:** Days `1–72` (`80%`)
  * **Validation:** Days `73–81` (`10%`, early stopping)
  * **Holdout Test:** Days `82–90` (`10%`, final reported portfolio benchmark)
* **Hyperparameters:**
  ```python
  LGBM_PARAMS = {
      "objective": "regression_l1",  # MAE robust against extreme outlier spikes
      "metric": ["mae", "rmse"],
      "learning_rate": 0.05,
      "num_leaves": 63,
      "min_child_samples": 30,
      "feature_fraction": 0.85,
      "bagging_fraction": 0.85,
      "bagging_freq": 1,
      "n_estimators": 800,
      "random_state": 42,
      "n_jobs": 2,  # Respects 16 GB laptop CPU budget
  }
  ```
* **Artifact Persistence:** Saved to `s3://geosurge-warehouse/models/lgbm_demand_{version}.joblib` + `metadata.json` containing validation WAPE, RMSE, Precision@Top-10%, and feature schema hash.

### Evaluation Metrics (Reported in `README.md` Section 6)
1. **WAPE (Weighted Absolute Percentage Error):**
   $$\text{WAPE} = \frac{\sum |y_i - \hat{y}_i|}{\sum y_i} \times 100\% \quad (\text{Target } < 12.0\%)$$
2. **RMSE:** Root Mean Squared Error in orders/hour.
3. **Precision@Top-10% Demand Surges:** Fraction of the model's top-10% highest `exogenous_lift_pct` predictions that correspond to true top-10% actual exogenous surges (compared explicitly against a **Seasonal Naive Baseline** predicting `orders_lag_168h`). Target: `> 0.80`.

---

## 3.4 Counterfactual Spike Score & Ad-Multiplier Calibration (`forecasting/score.py`)

A raw prediction of `240 orders/hr` means nothing without knowing whether `235` was already expected on a Friday night. GeoSurge runs **two forward passes** per `(pin_code, forecast_hour_utc)`:

1. **Actual Forecast ($\hat{y}_{\text{actual}}$):** Predict using live/forecast weather, AQI, and event features $X$.
2. **Counterfactual Neutral Baseline ($\hat{y}_{\text{base}}$):** Clone feature matrix $X_{\text{neutral}}$ with exogenous shocks zeroed (and collinear weather features reset to city 7d/monthly neutral medians):
   * `precip_mm = 0.0`, `precip_rolling_3h = 0.0`, `precip_rolling_6h = 0.0`, `precip_delta_1h = 0.0`, `is_heavy_rain = 0`
   * `temp_c = city_neutral_temp_c`, `apparent_temp_c = min(apparent_temp_c, 30.0)`, `temp_delta_2h = 0.0`, `temp_anomaly_city_c = 0.0`, `humidity_pct = city_neutral_humidity_pct`, `wind_kmh = city_neutral_wind_kmh`
   * `us_aqi = 60`, `pm25_ugm3 = 18.0`, `is_severe_aqi = 0`
   * `event_intensity = 0.0`, `is_cricket_window = 0`, `is_festival_day = 0`
3. **Exogenous Lift Percentage:**
   $$\text{exogenous\_lift\_pct} = \frac{\hat{y}_{\text{actual}} - \hat{y}_{\text{base}}}{\max(\hat{y}_{\text{base}}, 10.0)} \times 100$$
4. **Volume-Damped Spike Score ($0$–$100$):**
   Prevents low-volume 3 AM noise (e.g., `12 → 18` orders) from triggering expensive prime-time ad budgets:
   $$w_{\text{vol}} = \min\left(1.0,\ \frac{\hat{y}_{\text{actual}}}{60.0}\right), \qquad \text{spike\_score} = \text{clip}\left(100 \cdot \frac{\max(0,\ \text{exogenous\_lift\_pct})}{55.0} \cdot w_{\text{vol}},\ 0,\ 100\right)$$
5. **Recommended Ad Budget Multiplier (`1.0x` to `2.5x`):**
   $$\text{recommended\_multiplier} = \begin{cases} 1.00 & \text{if } \text{spike\_score} < 50 \\ \text{round}\left(1.0 + 1.5 \cdot \frac{\text{spike\_score} - 50}{50},\ 2\right) & \text{if } \text{spike\_score} \ge 50 \end{cases}$$
6. **SHAP Driver Explainability (`top_drivers_json` & `primary_driver_category`):**
   Uses interventional `shap.TreeExplainer(model, data=X_neutral, feature_perturbation="interventional")` on exogenous feature columns so attributions explain lift directly against the counterfactual neutral baseline $X_{\text{neutral}}$ (reconciling to $\hat{y}_{\text{actual}} - \hat{y}_{\text{base}}$) rather than the global training mean. In addition to human-readable `primary_driver`, `score.py` aggregates positive SHAP impacts by exogenous driver group to emit a normalized `primary_driver_category` (`RAIN`, `HEAT`, `AQI`, `EVENT`, or `NONE` if `spike_score < 20`) consumed by the Weather-to-SKU Creative Router in `engine/`:
   ```json
   [
     {"driver": "Heavy Rainfall (18.6 mm/hr)", "feature": "precip_mm", "category": "RAIN", "impact_orders": 48.2},
     {"driver": "3h Rain Accumulation (34.1 mm)", "feature": "precip_rolling_3h", "category": "RAIN", "impact_orders": 16.5},
     {"driver": "IPL Evening Match", "feature": "event_intensity", "category": "EVENT", "impact_orders": 11.4}
   ]
   ```

### 3.4.1 Zero-POS Cold-Start Prior Mode (`COLD_START_MIN_HISTORY_DAYS = 14`)
To allow new customers or newly added pin codes to launch immediately without waiting 90 days for historical POS logs:
* Before running LightGBM inference for a pin code $p$, `forecasting/score.py` checks observed non-null history depth in `silver.spatiotemporal_hourly`.
* **If history `< 14` days (`scoring_mode = "COLD_START_PRIOR"`, `model_version = "cold_start_prior_v1"`):**
  * Computes both the neutral counterfactual baseline and exogenous forecast directly via `shared/causal_demand.py`:
    $$\hat{y}_{\text{base}} = B_p \cdot S_{\text{hour}}(h_{\text{IST}}) \cdot S_{\text{dow}}(d_{\text{IST}}), \qquad \hat{y}_{\text{actual}} = \hat{y}_{\text{base}} \cdot M_{\text{rain}} \cdot M_{\text{heat}} \cdot M_{\text{aqi}} \cdot M_{\text{event}}$$
  * Populates `counterfactual_baseline_orders = y_base`, `predicted_orders = y_actual`, `exogenous_lift_pct = ((y_actual - y_base) / max(y_base, 10.0)) * 100`, volume damping $w_{\text{vol}} = \min(1.0,\ \hat{y}_{\text{actual}} / 60.0)$, `0–100` `spike_score`, `recommended_multiplier`, and analytic per-factor driver attributions (`top_drivers_json` + `primary_driver_category`) into both Iceberg `gold.demand_predictions` and ClickHouse `gold_demand_scores`.
* **Automatic Handoff:** Once a pin accumulates `>= 14` days of observed POS data and a trained LightGBM artifact exists, `score.py` automatically transitions that pin to `scoring_mode = "LGBM"` on the next scoring cycle. *(Because Step 3.1 backfills 90 days for all 30 pins, `tests/test_forecasting_pipeline.py` verifies this handoff using an explicit synthetic `< 14`-day Silver fixture.)*

---

## 3.5 Apache Airflow 3.4.0 TaskFlow Orchestration (`dags/`)

Airflow 3.4.0 (custom `dags/Dockerfile` extending `apache/airflow:3.4.0` with Python 3.12, `lightgbm`, `shap`, `pyiceberg`, `clickhouse-connect`, and `apache-airflow-providers-docker`, using Postgres 17 `airflow_meta`; requires standalone `airflow-dag-processor` alongside `airflow-apiserver` and `airflow-scheduler`) runs inside Docker profile `ml-batch` (`3072m` RAM cap, mounting `/var/run/docker.sock` for `DockerOperator`).

### DAG 1: `dags/dag_hourly_medallion_and_score.py`
* **Schedule:** `@hourly` (minute `:05` past each hour, `catchup=False`, `max_active_runs=1`).
* **TaskFlow Graph:**
  1. `check_bronze_freshness` — Verifies Iceberg `bronze.weather_raw` received records within last 65 min.
  2. `run_silver_gold_merge` — Uses `DockerOperator` against `spark-runner` to execute `lakehouse/batch_medallion_silver_gold.py --lookback-hours 6` (reads `6 + 168h` Silver history for 24h/168h lags, `MERGE INTO`s 6h target window).
  3. `score_next_24h_horizon` — Executes `forecasting/score.py --horizon-hours 24` locally in Airflow, reading the latest `is_forecast = true` weather/AQI rows from `bronze.weather_raw` + `orders_lag_24h`/`orders_lag_168h` from `silver.spatiotemporal_hourly` + `bronze.events_raw`, writing predictions to Iceberg `gold.demand_predictions`, AND enriching `zone_name`/`lat`/`lon`/weather fields from `shared/pincodes.json` into ClickHouse `geosurge_olap.gold_demand_scores`.
  4. `notify_trigger_engine` — Calls `POST http://engine:8000/internal/evaluate-now` so FastAPI immediately evaluates newly scored pin codes against hysteresis rules.

### DAG 2: `dags/dag_weekly_retrain_and_compact.py`
* **Schedule:** `0 21 * * 6` (Sunday 02:30 IST).
* **TaskFlow Graph:**
  1. `compact_iceberg_tables` — Uses `DockerOperator` against `spark-runner` to call Iceberg stored procedures `geosurge_lake.system.rewrite_data_files(...)` and `expire_snapshots(...)` on Bronze/Silver/Gold to prevent small-file bloat.
  2. `retrain_lightgbm_candidate` — Trains a challenger model on the trailing 90 days of `gold.hourly_demand_features`.
  3. `champion_challenger_gate` — Promotes challenger to active `latest` pointer in SeaweedFS ONLY IF `challenger_wape <= champion_wape` (and `< 12.0%`) with `precision_at_10 >= 0.80` (prevents cumulative weekly WAPE drift).
