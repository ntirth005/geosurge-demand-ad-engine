"""Benchmark ClickHouse OLAP serving latency on `geosurge_olap.gold_demand_scores` (Step 2.3).

Seeds 30 pin codes x 24 forecast hours (= 720 rows) into `geosurge_olap.gold_demand_scores`
when needed, runs N iterations of the View 1 heatmap / live spikes aggregation query using
`FINAL`, reports min / median / p95 / max latency in milliseconds, and asserts p95 < 50 ms.

Usage:
  python scripts/bench_clickhouse.py --iterations 100
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

# Ensure repo root is importable when invoked as `python scripts/bench_clickhouse.py`
REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from shared import load_pincodes_raw  # noqa: E402

GOLD_DEMAND_SCORES_COLUMNS = [
    "city_id",
    "pin_code",
    "zone_name",
    "lat",
    "lon",
    "cohort",
    "forecast_hour_utc",
    "temp_c",
    "precip_mm",
    "us_aqi",
    "event_intensity",
    "predicted_orders",
    "counterfactual_baseline_orders",
    "exogenous_lift_pct",
    "spike_score",
    "recommended_multiplier",
    "primary_driver",
    "primary_driver_category",
    "top_drivers_json",
    "scoring_mode",
    "model_version",
    "scored_at_utc",
]

BENCH_MODEL_VERSION = "bench-seed-v1"

HEATMAP_QUERY = """
SELECT
    city_id,
    pin_code,
    any(zone_name) AS zone_name,
    any(lat) AS lat,
    any(lon) AS lon,
    any(cohort) AS cohort,
    forecast_hour_utc,
    argMax(spike_score, scored_at_utc) AS spike_score,
    argMax(predicted_orders, scored_at_utc) AS predicted_orders,
    argMax(counterfactual_baseline_orders, scored_at_utc) AS counterfactual_baseline_orders,
    argMax(exogenous_lift_pct, scored_at_utc) AS exogenous_lift_pct,
    argMax(recommended_multiplier, scored_at_utc) AS recommended_multiplier,
    argMax(precip_mm, scored_at_utc) AS precip_mm,
    argMax(us_aqi, scored_at_utc) AS us_aqi,
    argMax(primary_driver, scored_at_utc) AS primary_driver,
    argMax(primary_driver_category, scored_at_utc) AS primary_driver_category,
    argMax(scoring_mode, scored_at_utc) AS scoring_mode
FROM geosurge_olap.gold_demand_scores FINAL
WHERE forecast_hour_utc >= %(start_utc)s
  AND forecast_hour_utc < %(end_utc)s
GROUP BY city_id, pin_code, forecast_hour_utc
ORDER BY spike_score DESC
LIMIT 30
"""


def build_seed_rows(
    base_hour_utc: datetime | None = None,
    hours: int = 24,
) -> list[list[Any]]:
    """Build deterministic 30 pins x `hours` forecast rows for `gold_demand_scores`."""
    pincodes = load_pincodes_raw()
    anchor_utc = (base_hour_utc or datetime.now(timezone.utc)).astimezone(timezone.utc).replace(
        minute=0, second=0, microsecond=0
    )
    scored_at_utc = anchor_utc

    rows: list[list[Any]] = []
    for idx, pin in enumerate(pincodes):
        city_id = str(pin["city_id"])
        pin_code = str(pin["pin_code"])
        zone_name = str(pin["zone_name"])
        lat = float(pin["lat"])
        lon = float(pin["lon"])
        cohort = str(pin["cohort"])
        baseline = float(pin["baseline_hourly_orders"])

        for h in range(hours):
            forecast_hour_utc = anchor_utc + timedelta(hours=h)
            precip_mm = round(max(0.0, 4.5 * math.sin((idx + h) * 0.45)), 2)
            temp_c = round(27.0 + (4.0 if city_id == "DEL" else 1.5) + 3.0 * math.cos(h * 0.26), 2)
            us_aqi = int(190 if city_id == "DEL" else (85 + (idx * 7 + h * 3) % 80))
            event_intensity = round(0.75 if (h in (13, 14) and idx % 5 == 0) else 0.0, 2)

            lift_pct = round(min(65.0, precip_mm * 5.2 + (us_aqi - 100) * 0.08 + event_intensity * 25.0), 2)
            lift_pct = max(0.0, lift_pct)
            counterfactual = round(baseline * (0.85 + 0.35 * math.sin(h * 0.26 + 0.5)), 2)
            predicted = round(counterfactual * (1.0 + lift_pct / 100.0), 2)
            spike_score = round(min(99.0, 32.0 + lift_pct * 1.15), 2)
            rec_mult = round(1.0 + max(0.0, (spike_score - 50.0) / 50.0) * 1.1, 2)

            if precip_mm >= 2.0:
                driver = "precip_mm"
                category = "RAIN"
            elif us_aqi >= 175:
                driver = "us_aqi"
                category = "AQI"
            elif event_intensity > 0.0:
                driver = "event_intensity"
                category = "EVENT"
            else:
                driver = "temp_c"
                category = "HEAT"

            top_drivers_json = json.dumps(
                [
                    {"feature": driver, "shap_value": round(max(0.5, predicted - counterfactual), 2)},
                    {"feature": "rolling_3h_precip_mm", "shap_value": round(precip_mm * 0.8, 2)},
                    {"feature": "temp_anomaly_7d_c", "shap_value": 1.1},
                ]
            )

            rows.append(
                [
                    city_id,
                    pin_code,
                    zone_name,
                    lat,
                    lon,
                    cohort,
                    forecast_hour_utc,
                    temp_c,
                    precip_mm,
                    us_aqi,
                    event_intensity,
                    predicted,
                    counterfactual,
                    lift_pct,
                    spike_score,
                    rec_mult,
                    driver,
                    category,
                    top_drivers_json,
                    "LGBM",
                    BENCH_MODEL_VERSION,
                    scored_at_utc,
                ]
            )
    return rows


def percentile(sorted_values: list[float], pct: float) -> float:
    """Compute linear-interpolated percentile over pre-sorted numeric values."""
    if not sorted_values:
        raise ValueError("Cannot compute percentile of empty sequence")
    if len(sorted_values) == 1:
        return sorted_values[0]
    rank = (len(sorted_values) - 1) * (pct / 100.0)
    lo = int(math.floor(rank))
    hi = min(len(sorted_values) - 1, lo + 1)
    frac = rank - lo
    return sorted_values[lo] + (sorted_values[hi] - sorted_values[lo]) * frac


def run_benchmark(
    *,
    host: str,
    port: int,
    database: str,
    username: str,
    password: str,
    iterations: int,
    warmup: int,
    target_p95_ms: float,
    auto_seed: bool,
    force_seed: bool,
) -> dict[str, Any]:
    import clickhouse_connect

    client = clickhouse_connect.get_client(
        host=host,
        port=port,
        username=username,
        password=password,
        database=database,
        connect_timeout=5,
        send_receive_timeout=15,
    )
    try:
        existing_rows = int(client.command(f"SELECT count() FROM {database}.gold_demand_scores FINAL"))
        seeded_rows = 0
        expected_rows = 30 * 24

        if force_seed or (auto_seed and existing_rows < expected_rows):
            seed_rows = build_seed_rows(hours=24)
            client.insert(
                table="gold_demand_scores",
                data=seed_rows,
                column_names=GOLD_DEMAND_SCORES_COLUMNS,
                database=database,
            )
            seeded_rows = len(seed_rows)
            existing_rows = int(client.command(f"SELECT count() FROM {database}.gold_demand_scores FINAL"))

        # Determine active forecast window present in gold_demand_scores
        window_res = client.query(
            f"SELECT min(forecast_hour_utc), max(forecast_hour_utc) FROM {database}.gold_demand_scores FINAL"
        ).first_row
        start_utc = window_res[0]
        max_utc = window_res[1]
        if start_utc is None or max_utc is None:
            raise RuntimeError(f"{database}.gold_demand_scores is empty; re-run without --no-seed")
        end_utc = start_utc + timedelta(hours=24)

        params = {"start_utc": start_utc, "end_utc": end_utc}

        for _ in range(max(0, warmup)):
            client.query(HEATMAP_QUERY, parameters=params)

        latencies_ms: list[float] = []
        last_row_count = 0
        for _ in range(iterations):
            t0 = time.perf_counter()
            res = client.query(HEATMAP_QUERY, parameters=params)
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            latencies_ms.append(elapsed_ms)
            last_row_count = len(res.result_rows)

        view_rows = int(client.command(f"SELECT count() FROM {database}.hourly_actuals_vs_forecast"))
        actuals_rows = int(client.command(f"SELECT count() FROM {database}.hourly_actuals FINAL"))

        sorted_lat = sorted(latencies_ms)
        min_ms = sorted_lat[0]
        median_ms = percentile(sorted_lat, 50.0)
        p95_ms = percentile(sorted_lat, 95.0)
        max_ms = sorted_lat[-1]

        return {
            "host": f"{host}:{port}",
            "database": database,
            "seeded_rows": seeded_rows,
            "gold_demand_scores_rows": existing_rows,
            "hourly_actuals_rows": actuals_rows,
            "hourly_actuals_vs_forecast_rows": view_rows,
            "query_returned_rows": last_row_count,
            "iterations": iterations,
            "warmup": warmup,
            "min_ms": round(min_ms, 2),
            "median_ms": round(median_ms, 2),
            "p95_ms": round(p95_ms, 2),
            "max_ms": round(max_ms, 2),
            "target_p95_ms": target_p95_ms,
            "passed": p95_ms < target_p95_ms,
        }
    finally:
        client.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark ClickHouse OLAP serving latency (< 50 ms p95)")
    parser.add_argument("--host", default=os.getenv("CLICKHOUSE_HOST", "localhost"))
    parser.add_argument("--port", type=int, default=int(os.getenv("CLICKHOUSE_PORT", "8123")))
    parser.add_argument("--database", default=os.getenv("CLICKHOUSE_DB", "geosurge_olap"))
    parser.add_argument("--username", default=os.getenv("CLICKHOUSE_USER", "geosurge"))
    parser.add_argument("--password", default=os.getenv("CLICKHOUSE_PASSWORD", "geosurge_dev"))
    parser.add_argument("--iterations", type=int, default=100)
    parser.add_argument("--warmup", type=int, default=5)
    parser.add_argument("--target-p95-ms", type=float, default=50.0)
    parser.add_argument("--no-seed", action="store_true", help="Do not seed synthetic 30x24 rows if table is empty")
    parser.add_argument("--force-seed", action="store_true", help="Always insert synthetic 30x24 seed rows first")
    args = parser.parse_args()

    result = run_benchmark(
        host=args.host,
        port=args.port,
        database=args.database,
        username=args.username,
        password=args.password,
        iterations=args.iterations,
        warmup=args.warmup,
        target_p95_ms=args.target_p95_ms,
        auto_seed=not args.no_seed,
        force_seed=args.force_seed,
    )
    print(json.dumps(result, indent=2))
    if not result["passed"]:
        raise SystemExit(
            f"ClickHouse p95 latency {result['p95_ms']:.2f} ms exceeded target {args.target_p95_ms:.2f} ms"
        )


if __name__ == "__main__":
    main()
