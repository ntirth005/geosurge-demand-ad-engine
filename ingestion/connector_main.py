"""Single-provider CLI dispatcher for GeoSurge's 11 isolated Docker connector containers.

Usage (one container per provider):
    python -m ingestion.connector_main --connector weather
    python -m ingestion.connector_main --connector civic-news
    python -m ingestion.connector_main --connector search-trends
    python -m ingestion.connector_main --connector market-pulse
    python -m ingestion.connector_main --connector sports
    python -m ingestion.connector_main --connector traffic
    python -m ingestion.connector_main --connector events
    python -m ingestion.connector_main --connector pois
    python -m ingestion.connector_main --connector pos
    python -m ingestion.connector_main --connector wms
    python -m ingestion.connector_main --connector clickstream
"""

from __future__ import annotations

import argparse
import importlib
import logging
import threading
from typing import Any

from ingestion.base_connector import write_health_heartbeat
from ingestion.kafka_utils import GracefulShutdown

logger = logging.getLogger("geosurge.connector_main")

CONNECTOR_MODULES: dict[str, str] = {
    "weather": "ingestion.weather_poller",
    "civic-news": "ingestion.civic_news_connector",
    "search-trends": "ingestion.search_trends_connector",
    "market-pulse": "ingestion.market_pulse_connector",
    "sports": "ingestion.sports_schedule_poller",
    "traffic": "ingestion.traffic_poller",
    "events": "ingestion.events_feeder",
    "pois": "ingestion.nearby_events_poller",
    "pos": "ingestion.pos_simulator",
    "wms": "ingestion.wms_inventory_feeder",
    "clickstream": "ingestion.clickstream_simulator",
}


def resolve_connector_module(connector_id: str) -> Any:
    """Resolve and import a connector module by its canonical registry ID."""
    key = connector_id.strip().lower()
    module_path = CONNECTOR_MODULES.get(key)
    if not module_path:
        valid = ", ".join(sorted(CONNECTOR_MODULES.keys()))
        raise ValueError(f"Unknown connector '{connector_id}'. Valid connectors: {valid}")
    return importlib.import_module(module_path)


def _heartbeat_loop(connector_name: str, shutdown: GracefulShutdown, interval_sec: float = 20.0) -> None:
    while not shutdown.is_stopping:
        write_health_heartbeat(connector_name, status="healthy")
        shutdown.sleep(interval_sec)


def run_connector(connector_id: str, *, once: bool = False) -> None:
    """Execute one isolated connector with SIGTERM handling and Docker HEALTHCHECK heartbeats."""
    key = connector_id.strip().lower()
    container_name = f"geosurge-connector-{key}"
    module = resolve_connector_module(key)

    shutdown = GracefulShutdown()
    shutdown.register()
    write_health_heartbeat(container_name, status="starting")

    hb_thread = threading.Thread(
        target=_heartbeat_loop,
        args=(container_name, shutdown),
        name=f"{key}-heartbeat",
        daemon=True,
    )
    hb_thread.start()

    logger.info("Starting isolated connector container '%s' (module=%s, once=%s)", container_name, module.__name__, once)
    try:
        if once:
            try:
                module.run_forever(shutdown=shutdown, once=True)
            except TypeError:
                module.run_forever(shutdown=shutdown)
        else:
            module.run_forever(shutdown=shutdown)
    finally:
        shutdown.stop_event.set()
        logger.info("Isolated connector '%s' exited cleanly.", container_name)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser(description="GeoSurge Isolated Micro-Connector Entrypoint")
    parser.add_argument(
        "--connector",
        required=True,
        choices=sorted(CONNECTOR_MODULES.keys()),
        help="Single provider connector ID to run inside this container.",
    )
    parser.add_argument("--once", action="store_true", help="Run a single poll cycle and exit.")
    args = parser.parse_args()
    run_connector(args.connector, once=args.once)


if __name__ == "__main__":
    main()
