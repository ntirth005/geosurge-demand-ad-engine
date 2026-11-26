"""Unified multi-connector runner for the GeoSurge `ingestion` container.

Runs `weather_poller`, `events_feeder`, and `pos_simulator` concurrently inside a single
512 MB container and coordinates graceful SIGTERM shutdown + Kafka producer flushing.
"""

from __future__ import annotations

import logging
import threading

from ingestion import events_feeder, pos_simulator, weather_poller
from ingestion.kafka_utils import GracefulShutdown

logger = logging.getLogger("geosurge.ingestion.runner")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    shutdown = GracefulShutdown()
    shutdown.register()

    threads = [
        threading.Thread(
            target=weather_poller.run_forever,
            kwargs={"shutdown": shutdown},
            name="weather-poller",
            daemon=False,
        ),
        threading.Thread(
            target=events_feeder.run_forever,
            kwargs={"shutdown": shutdown},
            name="events-feeder",
            daemon=False,
        ),
        threading.Thread(
            target=pos_simulator.run_forever,
            kwargs={"shutdown": shutdown},
            name="pos-simulator",
            daemon=False,
        ),
    ]

    logger.info("Starting GeoSurge ingestion runner (weather_poller, events_feeder, pos_simulator)...")
    for t in threads:
        t.start()

    try:
        while not shutdown.is_stopping:
            if not any(t.is_alive() for t in threads):
                break
            shutdown.sleep(1.0)
    finally:
        shutdown.stop_event.set()
        for t in threads:
            t.join(timeout=15.0)
        logger.info("GeoSurge ingestion runner stopped cleanly.")


if __name__ == "__main__":
    main()
