"""Isolated Connector #4 (`geosurge-connector-market-pulse`): Rival ETA & Ad CPM Telemetry.

High-frequency (2-minute) producer simulating competitor dark-store ETA degradation and local
Meta/Google CPM auction pressure coupled to live weather and IST rush hours, emitting versioned
v1.0 SignalEnvelopes to `signals.market.competition`.
"""

from __future__ import annotations

import argparse
import logging
import os
from datetime import datetime

from ingestion.base_connector import BaseSignalConnector
from ingestion.kafka_utils import GracefulShutdown
from shared import load_pincodes_raw
from shared.live_signal_collectors import (
    collect_market_competition_signals,
    collect_weather_momentum_signals,
)
from shared.signal_envelope import SignalEnvelope


class MarketPulseConnector(BaseSignalConnector):
    connector_name = "geosurge-connector-market-pulse"
    target_topic = "signals.market.competition"
    default_interval_sec = int(os.getenv("MARKET_PULSE_INTERVAL_SEC", "120"))

    def __init__(self, *, allow_live_weather_context: bool = True, **kwargs: object) -> None:
        super().__init__(**kwargs)  # type: ignore[arg-type]
        self.pincodes = load_pincodes_raw()
        self.allow_live_weather_context = allow_live_weather_context
        self._cached_weather: dict[str, dict[str, float]] = {}
        self._weather_fetched_at: float = 0.0

    def fetch_and_transform(self, now_utc: datetime) -> list[SignalEnvelope]:
        # Refresh live weather coupling at most once every 15m to respect Open-Meteo quotas
        now_epoch = now_utc.timestamp()
        if (now_epoch - self._weather_fetched_at) > 900.0 or not self._cached_weather:
            _, self._cached_weather = collect_weather_momentum_signals(
                self.pincodes,
                now_utc=now_utc,
                allow_live_network=self.allow_live_weather_context,
            )
            self._weather_fetched_at = now_epoch

        return collect_market_competition_signals(
            self.pincodes,
            weather_by_pin=self._cached_weather,
            now_utc=now_utc,
        )


def run_forever(shutdown: GracefulShutdown | None = None, once: bool = False) -> None:
    MarketPulseConnector().run_forever(shutdown=shutdown, once=once)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser(description="GeoSurge Isolated Market Competition & CPM Pulse Connector")
    parser.add_argument("--once", action="store_true", help="Run one poll cycle and exit")
    args = parser.parse_args()
    run_forever(once=args.once)


if __name__ == "__main__":
    main()
