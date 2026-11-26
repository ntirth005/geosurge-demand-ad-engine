"""Closed-Loop Causal POS Order Simulator (`orders.pos.stream`).

Emits realistic micro-batched quick-commerce orders every 5 seconds across all 30 Indian
metro pin codes using `shared/causal_demand.py`. Polls `GET /internal/active-boosts` every
30 seconds with graceful 1.0x fallback when `engine:8000` is not yet running (Doc 2 Section 2.2.3).
"""

from __future__ import annotations

import argparse
import logging
import math
import os
import random
import time
from datetime import datetime, timezone
from typing import Any

from shared import load_pincodes_raw
from shared.causal_demand import (
    compute_expected_orders,
    select_sku_category_for_conditions,
)
from shared.schemas import OrderEvent

from ingestion.kafka_utils import (
    DEFAULT_USER_AGENT,
    GracefulShutdown,
    KafkaEventPublisher,
)

logger = logging.getLogger("geosurge.pos_simulator")

ORDERS_TOPIC = "orders.pos.stream"


def _poisson_sample(lam: float, rng: random.Random) -> int:
    """Pure-stdlib Knuth/Gaussian Poisson sampler for small per-5s order counts."""
    if lam <= 0.0:
        return 0
    if lam < 30.0:
        threshold = math.exp(-lam)
        k = 0
        p = 1.0
        while p > threshold:
            k += 1
            p *= rng.random()
        return k - 1
    return max(0, int(round(rng.gauss(lam, math.sqrt(lam)))))


def fetch_active_boosts(
    engine_url: str,
    internal_token: str,
    timeout_sec: float = 3.0,
) -> dict[str, float]:
    """Poll engine `/internal/active-boosts` with graceful empty-dict fallback (1.0x)."""
    import httpx

    url = f"{engine_url.rstrip('/')}/internal/active-boosts"
    timeout = httpx.Timeout(connect=2.0, read=timeout_sec, write=2.0, pool=2.0)
    headers = {
        "User-Agent": DEFAULT_USER_AGENT,
        "X-Internal-Token": internal_token,
    }
    try:
        with httpx.Client(timeout=timeout) as client:
            resp = client.get(url, headers=headers)
            resp.raise_for_status()
            data = resp.json()
            if isinstance(data, dict):
                return {str(k): max(1.0, float(v)) for k, v in data.items()}
    except Exception as exc:
        logger.warning("Engine active-boosts unavailable at %s (%s); using 1.0x fallback.", url, exc)
    return {}


def generate_tick_orders(
    pincodes: list[dict[str, Any]],
    active_boosts: dict[str, float],
    interval_sec: float = 5.0,
    now_utc: datetime | None = None,
    weather_overrides: dict[str, dict[str, float]] | None = None,
    rng: random.Random | None = None,
) -> list[dict[str, Any]]:
    """Generate micro-batched OrderEvent dictionaries for a single tick interval."""
    ts = now_utc or datetime.now(timezone.utc)
    gen = rng or random.Random()
    overrides = weather_overrides or {}
    fraction_of_hour = interval_sec / 3600.0
    orders: list[dict[str, Any]] = []

    for pin in pincodes:
        pin_code = pin["pin_code"]
        cohort = pin["cohort"]
        # Guardrail #8: Control pin codes NEVER receive an active ad boost
        ad_mult = active_boosts.get(pin_code, 1.0) if cohort == "TREATMENT" else 1.0
        cond = overrides.get(pin_code) or {}
        precip_mm = float(cond.get("precip_mm", 0.0))
        apparent_temp_c = float(cond.get("apparent_temp_c", 29.0))
        us_aqi = float(cond.get("us_aqi", 75.0))
        event_intensity = float(cond.get("event_intensity", 0.0))

        expected_hr = compute_expected_orders(
            baseline_hourly_orders=float(pin["baseline_hourly_orders"]),
            ts_utc=ts,
            precip_mm=precip_mm,
            apparent_temp_c=apparent_temp_c,
            us_aqi=us_aqi,
            event_intensity=event_intensity,
            active_ad_multiplier=ad_mult,
        )
        n_orders = _poisson_sample(expected_hr * fraction_of_hour, gen)
        avg_aov = float(pin["avg_order_value_inr"])

        for _ in range(n_orders):
            item_count = max(1, min(12, int(round(gen.gauss(3.2, 1.4)))))
            order_value = max(85.0, round(gen.gauss(avg_aov, avg_aov * 0.22), 2))
            sku_category = select_sku_category_for_conditions(
                precip_mm=precip_mm,
                apparent_temp_c=apparent_temp_c,
                us_aqi=us_aqi,
                event_intensity=event_intensity,
                rng=gen,
            )
            orders.append(
                {
                    "event_ts_utc": ts,
                    "pin_code": pin_code,
                    "city_id": pin["city_id"],
                    "cohort": cohort,
                    "sku_category": sku_category,
                    "order_value_inr": order_value,
                    "item_count": item_count,
                    "active_ad_multiplier": round(ad_mult, 2),
                    "is_simulated": True,
                }
            )
    return orders


def run_forever(
    shutdown: GracefulShutdown | None = None,
    once: bool = False,
    duration_sec: float | None = None,
) -> int:
    coord = shutdown or GracefulShutdown()
    coord.register()
    emit_interval_sec = float(os.getenv("POS_EMIT_INTERVAL_SEC", "5"))
    boost_refresh_sec = float(os.getenv("POS_BOOST_REFRESH_SEC", "30"))
    engine_url = os.getenv("ENGINE_URL", "http://engine:8000")
    internal_token = os.getenv("INTERNAL_SERVICE_TOKEN", "dev-internal-token-change-me")

    pincodes = load_pincodes_raw()
    publisher = KafkaEventPublisher(client_id="geosurge-pos-simulator")
    rng = random.Random()

    active_boosts: dict[str, float] = {}
    last_boost_poll = 0.0
    start_time = time.monotonic()
    total_published = 0

    try:
        while not coord.is_stopping:
            now_mono = time.monotonic()
            if now_mono - last_boost_poll >= boost_refresh_sec:
                active_boosts = fetch_active_boosts(engine_url, internal_token)
                last_boost_poll = now_mono

            batch = generate_tick_orders(
                pincodes=pincodes,
                active_boosts=active_boosts,
                interval_sec=emit_interval_sec,
                rng=rng,
            )
            for raw in batch:
                try:
                    event = OrderEvent.model_validate(raw)
                    publisher.publish_model(ORDERS_TOPIC, key=event.pin_code, model=event)
                    total_published += 1
                except Exception as exc:
                    publisher.publish_dlq(ORDERS_TOPIC, "pos_simulator", exc, raw)

            publisher.flush(timeout=5.0)
            logger.info("POS tick published %d orders (active_boosts=%d)", len(batch), len(active_boosts))

            if once:
                break
            if duration_sec is not None and (time.monotonic() - start_time) >= duration_sec:
                break
            coord.sleep(emit_interval_sec)
    finally:
        publisher.flush(timeout=10.0)
        logger.info("POS simulator flushed and stopped cleanly (total_published=%d).", total_published)
    return total_published


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser(description="GeoSurge Causal POS Order Simulator")
    parser.add_argument("--once", action="store_true", help="Emit a single 5-second micro-batch and exit")
    parser.add_argument("--duration-sec", type=float, default=None, help="Run for N seconds then exit")
    args = parser.parse_args()
    run_forever(once=args.once, duration_sec=args.duration_sec)


if __name__ == "__main__":
    main()
