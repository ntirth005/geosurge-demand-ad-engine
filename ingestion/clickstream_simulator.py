"""Live App Search & Clickstream Log Simulator (`signals.app.clickstream`).

Emits rolling 15-minute mobile/web app search velocity, trending queries,
zero-result intent spikes, and category add-to-cart rates across all 30 pins.
"""

from __future__ import annotations

import argparse
import logging
import os
from datetime import datetime, timezone
from typing import Any

from shared import load_pincodes_raw
from shared.product_assortment import (
    compute_sports_signal_for_pin,
    estimate_synthetic_road_traffic,
    generate_synthetic_clickstream_signals,
    get_curated_sports_matches,
)

from ingestion.kafka_utils import GracefulShutdown, KafkaEventPublisher

logger = logging.getLogger("geosurge.clickstream_simulator")

CLICKSTREAM_TOPIC = "signals.app.clickstream"


def publish_clickstream_once(
    publisher: KafkaEventPublisher,
    pincodes: list[dict[str, Any]],
) -> dict[str, int]:
    """Emit rolling 15m app search & clickstream snapshots for all 30 pins."""
    now_utc = datetime.now(timezone.utc)
    fixtures = get_curated_sports_matches("ALL", now_utc=now_utc)
    published = 0

    for pin in pincodes:
        pin_code = str(pin["pin_code"])
        city_id = str(pin["city_id"])
        sports = compute_sports_signal_for_pin(pin_code, city_id, fixtures, now_utc)
        traffic = estimate_synthetic_road_traffic(pin_code, city_id, now_utc)
        payload = generate_synthetic_clickstream_signals(
            pin_code=pin_code,
            city_id=city_id,
            now_utc=now_utc,
            sports_intensity=float(sports["sports_intensity"]),
            congestion_index=float(traffic["congestion_index"]),
        )
        publisher.publish_json(CLICKSTREAM_TOPIC, key=pin_code, payload=payload)
        published += 1

    publisher.flush()
    logger.info("App clickstream cycle complete: published=%d pin windows", published)
    return {"published": published}


def run_forever(shutdown: GracefulShutdown | None = None, once: bool = False) -> None:
    coord = shutdown or GracefulShutdown()
    coord.register()
    interval_sec = int(os.getenv("CLICKSTREAM_POLL_INTERVAL_SEC", "120"))
    pincodes = load_pincodes_raw()
    publisher = KafkaEventPublisher(client_id="geosurge-clickstream-sim")

    try:
        while not coord.is_stopping:
            publish_clickstream_once(publisher, pincodes)
            if once:
                break
            coord.sleep(interval_sec)
    finally:
        publisher.flush(timeout=10.0)
        logger.info("App clickstream simulator stopped cleanly.")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser(description="GeoSurge Live App Search & Clickstream Simulator")
    parser.add_argument("--once", action="store_true", help="Publish once and exit")
    args = parser.parse_args()
    run_forever(once=args.once)


if __name__ == "__main__":
    main()
