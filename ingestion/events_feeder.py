"""Local Events, Festivals & IPL Cricket Feeder (`events.local.feed`).

Publishes curated Indian festivals, T20/IPL match windows, and local metro events from
`shared/events_calendar_2026.json` into Kafka every 60 minutes (Doc 2 Section 2.2.2).
"""

from __future__ import annotations

import argparse
import logging
import os
from datetime import datetime, timedelta, timezone
from typing import Any

from shared import load_events_calendar_raw
from shared.schemas import LocalEvent

from ingestion.kafka_utils import GracefulShutdown, KafkaEventPublisher

logger = logging.getLogger("geosurge.events_feeder")

EVENTS_TOPIC = "events.local.feed"


def select_active_or_upcoming_events(
    calendar: list[dict[str, Any]],
    now_utc: datetime | None = None,
    lookahead_hours: int = 72,
    include_all: bool = False,
) -> list[dict[str, Any]]:
    """Filter events active now or starting within `lookahead_hours` (or return full calendar)."""
    ref = now_utc or datetime.now(timezone.utc)
    horizon = ref + timedelta(hours=lookahead_hours)
    selected: list[dict[str, Any]] = []

    for row in calendar:
        starts = datetime.fromisoformat(row["starts_at_utc"].replace("Z", "+00:00"))
        ends = datetime.fromisoformat(row["ends_at_utc"].replace("Z", "+00:00"))
        if include_all or (ends >= ref and starts <= horizon):
            selected.append(row)
    return selected


def publish_events_once(
    publisher: KafkaEventPublisher,
    include_all: bool = False,
    lookahead_hours: int = 72,
) -> dict[str, int]:
    """Validate and emit active/upcoming events to `events.local.feed`."""
    now_utc = datetime.now(timezone.utc)
    calendar = load_events_calendar_raw()
    candidates = select_active_or_upcoming_events(
        calendar=calendar,
        now_utc=now_utc,
        lookahead_hours=lookahead_hours,
        include_all=include_all,
    )

    # Always emit at least the upcoming 3 events if the calendar window is quiet so Bronze stays populated
    if not candidates and calendar:
        candidates = calendar[:3]

    published = 0
    dlq_count = 0
    for row in candidates:
        payload = {"event_ts_utc": now_utc, **row}
        try:
            event = LocalEvent.model_validate(payload)
            publisher.publish_model(EVENTS_TOPIC, key=event.city_id.value, model=event)
            published += 1
        except Exception as exc:
            publisher.publish_dlq(EVENTS_TOPIC, "events_feeder", exc, payload)
            dlq_count += 1

    publisher.flush()
    logger.info("Events feeder cycle complete: published=%d, dlq=%d", published, dlq_count)
    return {"published": published, "dlq": dlq_count}


def run_forever(shutdown: GracefulShutdown | None = None, once: bool = False, include_all: bool = False) -> None:
    coord = shutdown or GracefulShutdown()
    coord.register()
    interval_sec = int(os.getenv("EVENTS_POLL_INTERVAL_SEC", "3600"))
    publisher = KafkaEventPublisher(client_id="geosurge-events-feeder")

    try:
        while not coord.is_stopping:
            publish_events_once(publisher, include_all=include_all)
            if once:
                break
            coord.sleep(interval_sec)
    finally:
        publisher.flush(timeout=10.0)
        logger.info("Events feeder flushed and stopped cleanly.")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser(description="GeoSurge Local Events & IPL Feeder")
    parser.add_argument("--once", action="store_true", help="Publish once and exit")
    parser.add_argument("--all", dest="include_all", action="store_true", help="Emit entire 2026 calendar")
    args = parser.parse_args()
    run_forever(once=args.once, include_all=args.include_all)


if __name__ == "__main__":
    main()
