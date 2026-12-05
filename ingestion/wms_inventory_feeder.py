"""Dark-Store WMS Inventory Feed Producer (`signals.wms.inventory`).

Because live corporate dark-store WMS inventory feeds are proprietary and not
publicly exposed online, this connector emits deterministic synthetic per-pin
SKU stock, days-of-cover, stockout, and near-expiry snapshots (or reads an
optional local JSON/ERP export specified by `WMS_FEED_FILE`).
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from shared import load_pincodes_raw
from shared.product_assortment import generate_synthetic_wms_inventory

from ingestion.kafka_utils import GracefulShutdown, KafkaEventPublisher

logger = logging.getLogger("geosurge.wms_inventory_feeder")

WMS_TOPIC = "signals.wms.inventory"


def _load_file_overrides() -> dict[str, dict[str, dict[str, Any]]]:
    feed_path = os.getenv("WMS_FEED_FILE", "").strip()
    if not feed_path:
        return {}
    path = Path(feed_path)
    if not path.exists():
        logger.warning("WMS_FEED_FILE %s not found; using synthetic WMS inventory.", feed_path)
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else {}
    except Exception as exc:
        logger.warning("Failed reading WMS_FEED_FILE %s: %s", feed_path, exc)
        return {}


def publish_wms_once(publisher: KafkaEventPublisher, pincodes: list[dict[str, Any]]) -> dict[str, int]:
    """Emit per-pin SKU stock snapshots to `signals.wms.inventory`."""
    now_utc = datetime.now(timezone.utc)
    file_overrides = _load_file_overrides()
    published = 0

    for pin in pincodes:
        pin_code = str(pin["pin_code"])
        city_id = str(pin["city_id"])
        rows = generate_synthetic_wms_inventory(
            pin_code=pin_code,
            city_id=city_id,
            now_utc=now_utc,
            overrides=file_overrides.get(pin_code),
        )
        for row in rows:
            publisher.publish_json(WMS_TOPIC, key=pin_code, payload=row)
            published += 1

    publisher.flush()
    logger.info("WMS inventory cycle complete: published=%d SKU snapshots", published)
    return {"published": published}


def run_forever(shutdown: GracefulShutdown | None = None, once: bool = False) -> None:
    coord = shutdown or GracefulShutdown()
    coord.register()
    interval_sec = int(os.getenv("WMS_POLL_INTERVAL_SEC", "300"))
    pincodes = load_pincodes_raw()
    publisher = KafkaEventPublisher(client_id="geosurge-wms-feeder")

    try:
        while not coord.is_stopping:
            publish_wms_once(publisher, pincodes)
            if once:
                break
            coord.sleep(interval_sec)
    finally:
        publisher.flush(timeout=10.0)
        logger.info("WMS inventory feeder stopped cleanly.")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser(description="GeoSurge Dark-Store WMS Inventory Feeder")
    parser.add_argument("--once", action="store_true", help="Publish once and exit")
    args = parser.parse_args()
    run_forever(once=args.once)


if __name__ == "__main__":
    main()
