"""Nearby Local Events, India Public Holidays & Venues/POIs Poller (`signals.nearby.pois`).

Integrates open and freemium geospatial event APIs:
- Nager.Date Public Holidays API (India `IN`, free, no API key required)
- Ticketmaster Discovery API v2 (`TICKETMASTER_API_KEY`, 5,000 req/day free tier)
- OpenStreetMap Overpass API (`ENABLE_OSM_OVERPASS_LIVE=true`, free, no API key)

Falls back cleanly to GeoSurge's curated Indian metro stadiums, malls,
tech parks, concert zones, and festival calendar.
"""

from __future__ import annotations

import argparse
import logging
import os
from datetime import datetime, timezone
from typing import Any

from shared import load_pincodes_raw
from shared.product_assortment import (
    get_nearby_pois_and_events,
    parse_nager_holidays,
    parse_overpass_pois,
    parse_ticketmaster_events,
)

from ingestion.kafka_utils import (
    GracefulShutdown,
    KafkaEventPublisher,
    fetch_json_with_retries,
)

logger = logging.getLogger("geosurge.nearby_events_poller")

NEARBY_TOPIC = "signals.nearby.pois"
NAGER_HOLIDAYS_URL = "https://date.nager.at/api/v3/PublicHolidays/{year}/IN"
TICKETMASTER_URL = "https://app.ticketmaster.com/discovery/v2/events.json"
OVERPASS_URL = "https://overpass-api.de/api/interpreter"

CITY_BBOXES: dict[str, tuple[float, float, float, float]] = {
    "BLR": (12.88, 77.52, 13.05, 77.78),
    "BOM": (18.90, 72.79, 19.22, 72.95),
    "DEL": (28.44, 77.02, 28.68, 77.38),
}


def fetch_nearby_city_context(
    *,
    now_utc: datetime | None = None,
    ticketmaster_api_key: str | None = None,
    enable_osm_overpass: bool = False,
    allow_live_network: bool = True,
) -> tuple[dict[str, list[dict[str, Any]]], list[dict[str, Any]]]:
    """Fetch live India holidays and optional Ticketmaster/OSM POIs per city."""
    ref = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    tm_key = (ticketmaster_api_key if ticketmaster_api_key is not None else os.getenv("TICKETMASTER_API_KEY", "")).strip()
    city_pois: dict[str, list[dict[str, Any]]] = {"BLR": [], "BOM": [], "DEL": []}
    holidays: list[dict[str, Any]] = []

    if not allow_live_network:
        return city_pois, holidays

    try:
        import httpx

        timeout = httpx.Timeout(connect=4.0, read=10.0, write=4.0, pool=4.0)
        with httpx.Client(timeout=timeout) as client:
            # 1. Free no-key Nager.Date India Public Holidays
            try:
                raw_holidays = fetch_json_with_retries(
                    client,
                    NAGER_HOLIDAYS_URL.format(year=ref.year),
                    max_attempts=2,
                )
                if isinstance(raw_holidays, list):
                    holidays = parse_nager_holidays(raw_holidays, ref)
            except Exception as exc:
                logger.warning("Nager.Date India holidays fetch failed: %s", exc)

            # 2. Optional Ticketmaster Discovery v2 nearby events
            if tm_key:
                city_centers = {"BLR": "12.9716,77.5946", "BOM": "19.0760,72.8777", "DEL": "28.6139,77.2090"}
                for cid, latlong in city_centers.items():
                    try:
                        payload = fetch_json_with_retries(
                            client,
                            TICKETMASTER_URL,
                            params={"apikey": tm_key, "latlong": latlong, "radius": 25, "unit": "km", "size": 15},
                            max_attempts=2,
                        )
                        city_pois[cid].extend(parse_ticketmaster_events(payload, cid))
                    except Exception as exc:
                        logger.warning("Ticketmaster fetch failed for %s: %s", cid, exc)

            # 3. Optional OSM Overpass stadiums/malls/office parks
            if enable_osm_overpass:
                for cid, (s, w, n, e) in CITY_BBOXES.items():
                    query = (
                        f"[out:json][timeout:15];("
                        f'node["leisure"="stadium"]({s},{w},{n},{e});'
                        f'way["shop"="mall"]({s},{w},{n},{e});'
                        f");out center 15;"
                    )
                    try:
                        resp = client.post(OVERPASS_URL, data={"data": query})
                        resp.raise_for_status()
                        city_pois[cid].extend(parse_overpass_pois(resp.json(), cid))
                    except Exception as exc:
                        logger.warning("OSM Overpass fetch failed for %s: %s", cid, exc)
    except ImportError:
        logger.warning("httpx unavailable; using curated nearby POIs fallback.")

    return city_pois, holidays


def poll_once(publisher: KafkaEventPublisher, pincodes: list[dict[str, Any]]) -> dict[str, int]:
    """Emit nearby events/POI context per pin code to `signals.nearby.pois`."""
    now_utc = datetime.now(timezone.utc)
    enable_osm = os.getenv("ENABLE_OSM_OVERPASS_LIVE", "false").lower() == "true"
    city_pois, holidays = fetch_nearby_city_context(
        now_utc=now_utc,
        enable_osm_overpass=enable_osm,
    )
    published = 0

    for pin in pincodes:
        pin_code = str(pin["pin_code"])
        city_id = str(pin["city_id"])
        summary = get_nearby_pois_and_events(
            pin_code=pin_code,
            city_id=city_id,
            now_utc=now_utc,
            live_pois=city_pois.get(city_id) or None,
            live_holidays=holidays,
        )
        publisher.publish_json(NEARBY_TOPIC, key=pin_code, payload=summary)
        published += 1

    publisher.flush()
    logger.info("Nearby events/POIs poll complete: published=%d pins", published)
    return {"published": published}


def run_forever(shutdown: GracefulShutdown | None = None, once: bool = False) -> None:
    coord = shutdown or GracefulShutdown()
    coord.register()
    interval_sec = int(os.getenv("NEARBY_EVENTS_POLL_INTERVAL_SEC", "3600"))
    pincodes = load_pincodes_raw()
    publisher = KafkaEventPublisher(client_id="geosurge-nearby-events-poller")

    try:
        while not coord.is_stopping:
            poll_once(publisher, pincodes)
            if once:
                break
            coord.sleep(interval_sec)
    finally:
        publisher.flush(timeout=10.0)
        logger.info("Nearby events/POIs poller stopped cleanly.")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser(description="GeoSurge Nearby Local Events & POIs Poller")
    parser.add_argument("--once", action="store_true", help="Poll once and exit")
    args = parser.parse_args()
    run_forever(once=args.once)


if __name__ == "__main__":
    main()
