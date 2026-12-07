"""Isolated Connector #3 (`geosurge-connector-search-trends`): Google Trends India RSS.

Polls Google Trends Daily Rising RSS (`geo=IN`), normalizes approximate search volumes,
maps consumer queries onto GeoSurge's 13 quick-commerce sections, and publishes versioned v1.0
SignalEnvelopes to `signals.search.trends`.
"""

from __future__ import annotations

import argparse
import logging
import os
from datetime import datetime

from ingestion.base_connector import BaseSignalConnector
from ingestion.kafka_utils import GracefulShutdown
from shared.live_signal_collectors import collect_search_trends_signals
from shared.signal_envelope import SignalEnvelope


class SearchTrendsConnector(BaseSignalConnector):
    connector_name = "geosurge-connector-search-trends"
    target_topic = "signals.search.trends"
    default_interval_sec = int(os.getenv("SEARCH_TRENDS_POLL_INTERVAL_SEC", "1200"))

    def __init__(self, *, allow_live_network: bool = True, **kwargs: object) -> None:
        super().__init__(**kwargs)  # type: ignore[arg-type]
        self.allow_live_network = allow_live_network

    def fetch_and_transform(self, now_utc: datetime) -> list[SignalEnvelope]:
        return collect_search_trends_signals(
            now_utc=now_utc,
            seen_cache=self.seen_cache,
            allow_live_network=self.allow_live_network,
        )


def run_forever(shutdown: GracefulShutdown | None = None, once: bool = False) -> None:
    SearchTrendsConnector().run_forever(shutdown=shutdown, once=once)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser(description="GeoSurge Isolated Search Trends RSS Connector")
    parser.add_argument("--once", action="store_true", help="Run one poll cycle and exit")
    args = parser.parse_args()
    run_forever(once=args.once)


if __name__ == "__main__":
    main()
