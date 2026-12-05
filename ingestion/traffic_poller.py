"""Real-Time Road Traffic Congestion Poller (`signals.road.traffic`).

Integrates external road traffic APIs when keys are configured:
- TomTom Traffic Flow Segment Data API v4 (`TOMTOM_API_KEY`, free tier no CC)
- HERE Traffic Flow API v7 (`HERE_API_KEY`, freemium tier)

Falls back deterministically to GeoSurge's IST rush-hour + rainfall congestion
model when API keys are unset or rate limits are reached.
"""

from __future__ import annotations

import argparse
import logging
import os
from datetime import datetime, timezone
from typing import Any

from shared import load_pincodes_raw
from shared.product_assortment import (
    estimate_synthetic_road_traffic,
    parse_here_flow_response,
    parse_tomtom_flow_response,
)
from shared.schemas import RoadTrafficEvent

from ingestion.kafka_utils import (
    GracefulShutdown,
    KafkaEventPublisher,
    fetch_json_with_retries,
)

logger = logging.getLogger("geosurge.traffic_poller")

TRAFFIC_TOPIC = "signals.road.traffic"
TOMTOM_FLOW_URL = "https://api.tomtom.com/traffic/services/4/flowSegmentData/absolute/10/json"
HERE_FLOW_URL = "https://data.traffic.hereapi.com/v7/flow"


def fetch_traffic_for_pin(
    pin_row: dict[str, Any],
    *,
    now_utc: datetime | None = None,
    precip_mm: float = 0.0,
    tomtom_api_key: str | None = None,
    here_api_key: str | None = None,
    client: Any | None = None,
) -> dict[str, Any]:
    """Fetch live road traffic flow for one pin centroid, falling back cleanly."""
    ref = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    pin_code = str(pin_row["pin_code"])
    city_id = str(pin_row["city_id"])
    lat = float(pin_row["lat"])
    lon = float(pin_row["lon"])

    tt_key = (tomtom_api_key if tomtom_api_key is not None else os.getenv("TOMTOM_API_KEY", "")).strip()
    hr_key = (here_api_key if here_api_key is not None else os.getenv("HERE_API_KEY", "")).strip()

    if client is not None and tt_key:
        try:
            payload = fetch_json_with_retries(
                client,
                TOMTOM_FLOW_URL,
                params={"key": tt_key, "point": f"{lat:.5f},{lon:.5f}", "unit": "KMPH"},
                max_attempts=2,
            )
            return parse_tomtom_flow_response(pin_code, city_id, payload, now_utc=ref)
        except Exception as exc:
            logger.warning("TomTom traffic fetch failed for %s: %s", pin_code, exc)

    if client is not None and hr_key:
        try:
            payload = fetch_json_with_retries(
                client,
                HERE_FLOW_URL,
                params={
                    "apiKey": hr_key,
                    "in": f"circle:{lat:.5f},{lon:.5f};r=1500",
                    "locationReferencing": "none",
                },
                max_attempts=2,
            )
            return parse_here_flow_response(pin_code, city_id, payload, now_utc=ref)
        except Exception as exc:
            logger.warning("HERE traffic fetch failed for %s: %s", pin_code, exc)

    return estimate_synthetic_road_traffic(pin_code, city_id, ref, precip_mm=precip_mm)


def poll_once(publisher: KafkaEventPublisher, pincodes: list[dict[str, Any]]) -> dict[str, int]:
    """Poll road traffic across all 30 pins and emit `RoadTrafficEvent` messages."""
    now_utc = datetime.now(timezone.utc)
    tt_key = os.getenv("TOMTOM_API_KEY", "").strip()
    hr_key = os.getenv("HERE_API_KEY", "").strip()
    published = 0
    dlq_count = 0

    http_client: Any | None = None
    if tt_key or hr_key:
        try:
            import httpx

            http_client = httpx.Client(timeout=httpx.Timeout(connect=4.0, read=8.0, write=4.0, pool=4.0))
        except ImportError:
            http_client = None

    try:
        for pin in pincodes:
            record = fetch_traffic_for_pin(
                pin,
                now_utc=now_utc,
                tomtom_api_key=tt_key,
                here_api_key=hr_key,
                client=http_client,
            )
            try:
                event = RoadTrafficEvent.model_validate(record)
                publisher.publish_model(TRAFFIC_TOPIC, key=event.pin_code, model=event)
                published += 1
            except Exception as exc:
                publisher.publish_dlq(TRAFFIC_TOPIC, "traffic_poller", exc, record)
                dlq_count += 1
    finally:
        if http_client is not None:
            http_client.close()

    publisher.flush()
    logger.info("Road traffic poll complete: published=%d, dlq=%d", published, dlq_count)
    return {"published": published, "dlq": dlq_count}


def run_forever(shutdown: GracefulShutdown | None = None, once: bool = False) -> None:
    coord = shutdown or GracefulShutdown()
    coord.register()
    interval_sec = int(os.getenv("TRAFFIC_POLL_INTERVAL_SEC", "600"))
    pincodes = load_pincodes_raw()
    publisher = KafkaEventPublisher(client_id="geosurge-traffic-poller")

    try:
        while not coord.is_stopping:
            poll_once(publisher, pincodes)
            if once:
                break
            coord.sleep(interval_sec)
    finally:
        publisher.flush(timeout=10.0)
        logger.info("Road traffic poller stopped cleanly.")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser(description="GeoSurge Real-Time Road Traffic Poller")
    parser.add_argument("--once", action="store_true", help="Poll once and exit")
    args = parser.parse_args()
    run_forever(once=args.once)


if __name__ == "__main__":
    main()
