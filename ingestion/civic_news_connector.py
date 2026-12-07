"""Isolated Connector #2 (`geosurge-connector-civic-news`): Google News India RSS + NLP.

Polls per-metro Google News RSS feeds (`BLR`, `BOM`, `DEL`), deduplicates via bounded LRU cache,
classifies Power Outages, Waterlogging, Bandh/Strikes, and Dengue/Flu advisories, and publishes
versioned v1.0 SignalEnvelopes to `signals.disruptions.news`.
"""

from __future__ import annotations

import argparse
import logging
import os
from datetime import datetime

from ingestion.base_connector import BaseSignalConnector
from ingestion.kafka_utils import GracefulShutdown
from shared.live_signal_collectors import collect_civic_news_signals
from shared.signal_envelope import SignalEnvelope


class CivicNewsConnector(BaseSignalConnector):
    connector_name = "geosurge-connector-civic-news"
    target_topic = "signals.disruptions.news"
    default_interval_sec = int(os.getenv("CIVIC_NEWS_POLL_INTERVAL_SEC", "600"))

    def __init__(self, *, allow_live_network: bool = True, **kwargs: object) -> None:
        super().__init__(**kwargs)  # type: ignore[arg-type]
        self.allow_live_network = allow_live_network

    def fetch_and_transform(self, now_utc: datetime) -> list[SignalEnvelope]:
        return collect_civic_news_signals(
            cities=["BLR", "BOM", "DEL"],
            now_utc=now_utc,
            seen_cache=self.seen_cache,
            allow_live_network=self.allow_live_network,
        )


def run_forever(shutdown: GracefulShutdown | None = None, once: bool = False) -> None:
    CivicNewsConnector().run_forever(shutdown=shutdown, once=once)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser(description="GeoSurge Isolated Civic News RSS Connector")
    parser.add_argument("--once", action="store_true", help="Run one poll cycle and exit")
    args = parser.parse_args()
    run_forever(once=args.once)


if __name__ == "__main__":
    main()
