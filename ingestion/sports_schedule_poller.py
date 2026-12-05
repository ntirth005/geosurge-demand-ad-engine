"""Official Sports Match Schedules Poller (`signals.sports.schedule` + `events.local.feed`).

Integrates real external sports schedule APIs when keys/network are available:
- CricketData.org / CricAPI (`/v1/currentMatches`, free tier ~100 req/day)
- TheSportsDB (`/api/v1/json/{key}/eventsday.php`, free tier key='3', 30 req/min)
- Football-Data.org (`/v4/matches`, free tier 10 req/min)

Falls back seamlessly to curated Indian IPL / Cricket / ISL metro match schedules
when API keys are absent or upstream endpoints are unreachable.
"""

from __future__ import annotations

import argparse
import logging
import os
from datetime import datetime, timedelta, timezone
from typing import Any

from shared.product_assortment import (
    get_curated_sports_matches,
    parse_cricketdata_matches,
    parse_thesportsdb_events,
)
from shared.schemas import EventCategory, LocalEvent, SportsMatchEvent

from ingestion.kafka_utils import (
    GracefulShutdown,
    KafkaEventPublisher,
    fetch_json_with_retries,
)

logger = logging.getLogger("geosurge.sports_schedule_poller")

SPORTS_TOPIC = "signals.sports.schedule"
EVENTS_TOPIC = "events.local.feed"

CRICKETDATA_URL = "https://api.cricketdata.org/v1/currentMatches"
THESPORTSDB_DAY_URL = "https://www.thesportsdb.com/api/v1/json/{api_key}/eventsday.php"
FOOTBALL_DATA_URL = "https://api.football-data.org/v4/matches"


def fetch_sports_schedules(
    *,
    now_utc: datetime | None = None,
    cricketdata_api_key: str | None = None,
    thesportsdb_api_key: str | None = None,
    football_data_api_key: str | None = None,
    allow_live_network: bool = True,
) -> list[dict[str, Any]]:
    """Fetch official sports fixtures from configured live APIs with curated fallback."""
    ref = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    cric_key = (cricketdata_api_key if cricketdata_api_key is not None else os.getenv("CRICKETDATA_API_KEY", "")).strip()
    tsdb_key = (thesportsdb_api_key if thesportsdb_api_key is not None else os.getenv("THESPORTSDB_API_KEY", "")).strip()
    fd_key = (football_data_api_key if football_data_api_key is not None else os.getenv("FOOTBALL_DATA_API_KEY", "")).strip()

    live_matches: list[dict[str, Any]] = []
    if allow_live_network and (cric_key or tsdb_key or fd_key):
        try:
            import httpx

            timeout = httpx.Timeout(connect=4.0, read=8.0, write=4.0, pool=4.0)
            with httpx.Client(timeout=timeout) as client:
                if cric_key:
                    try:
                        payload = fetch_json_with_retries(
                            client, CRICKETDATA_URL, params={"apikey": cric_key, "offset": 0}
                        )
                        live_matches.extend(parse_cricketdata_matches(payload, now_utc=ref))
                    except Exception as exc:
                        logger.warning("CricketData.org fetch failed: %s", exc)

                if tsdb_key:
                    day_str = ref.date().isoformat()
                    for sport_name in ("Cricket", "Soccer"):
                        try:
                            payload = fetch_json_with_retries(
                                client,
                                THESPORTSDB_DAY_URL.format(api_key=tsdb_key),
                                params={"d": day_str, "s": sport_name},
                            )
                            live_matches.extend(parse_thesportsdb_events(payload, now_utc=ref))
                        except Exception as exc:
                            logger.warning("TheSportsDB (%s) fetch failed: %s", sport_name, exc)

                if fd_key:
                    try:
                        resp = client.get(
                            FOOTBALL_DATA_URL,
                            headers={"X-Auth-Token": fd_key},
                            params={"dateFrom": ref.date().isoformat(), "dateTo": ref.date().isoformat()},
                        )
                        resp.raise_for_status()
                        for m in (resp.json().get("matches") or [])[:15]:
                            home = ((m.get("homeTeam") or {}).get("name") or "Home").strip()
                            away = ((m.get("awayTeam") or {}).get("name") or "Away").strip()
                            utc_date = str(m.get("utcDate") or ref.isoformat()).replace("Z", "+00:00")
                            starts = datetime.fromisoformat(utc_date).astimezone(timezone.utc)
                            live_matches.append(
                                {
                                    "match_id": f"fdata-{m.get('id')}",
                                    "sport": "FOOTBALL",
                                    "league": str((m.get("competition") or {}).get("name") or "Football"),
                                    "match_name": f"{home} vs {away}",
                                    "venue": str(m.get("venue") or "Broadcast Match"),
                                    "city_id": "ALL",
                                    "venue_pin_code": None,
                                    "starts_at_utc": starts.isoformat(),
                                    "ends_at_utc": (starts + timedelta(hours=2, minutes=30)).isoformat(),
                                    "impact_score": 0.72,
                                    "target_categories": ["SNACKS_PARTY", "COLD_DRINKS_ICE_CREAM"],
                                    "source": "live_api:football_data",
                                }
                            )
                    except Exception as exc:
                        logger.warning("Football-Data.org fetch failed: %s", exc)
        except ImportError:
            logger.warning("httpx unavailable; using curated sports schedules fallback.")

    if not live_matches:
        return get_curated_sports_matches("ALL", now_utc=ref)
    return live_matches


def poll_once(publisher: KafkaEventPublisher) -> dict[str, int]:
    """Fetch sports schedules and emit to `signals.sports.schedule` and `events.local.feed`."""
    now_utc = datetime.now(timezone.utc)
    fixtures = fetch_sports_schedules(now_utc=now_utc)
    published = 0
    mirrored_events = 0
    dlq_count = 0

    for item in fixtures:
        try:
            starts = datetime.fromisoformat(str(item["starts_at_utc"]).replace("Z", "+00:00"))
            ends = datetime.fromisoformat(str(item["ends_at_utc"]).replace("Z", "+00:00"))
            if ends <= starts:
                ends = starts + timedelta(hours=3)
            model = SportsMatchEvent(
                match_id=str(item["match_id"]),
                event_ts_utc=now_utc,
                sport=str(item.get("sport", "CRICKET")).upper(),  # type: ignore[arg-type]
                league=str(item.get("league", "Sports League")),
                match_name=str(item["match_name"]),
                venue=str(item.get("venue", "Stadium")),
                city_id=str(item.get("city_id", "ALL")).upper(),  # type: ignore[arg-type]
                venue_pin_code=item.get("venue_pin_code"),
                starts_at_utc=starts,
                ends_at_utc=ends,
                impact_score=float(item.get("impact_score", 0.75)),
                source=str(item.get("source", "synthetic_fallback:curated_schedule")),
            )
            publisher.publish_model(SPORTS_TOPIC, key=model.city_id, model=model)
            published += 1

            # Mirror city-targeted high-impact cricket/sports matches into events.local.feed
            if model.city_id in ("BLR", "BOM", "DEL") and model.impact_score >= 0.65:
                local_evt = LocalEvent(
                    event_ts_utc=now_utc,
                    pin_code=None,
                    city_id=model.city_id,  # type: ignore[arg-type]
                    event_category=(
                        EventCategory.CRICKET_MATCH
                        if model.sport == "CRICKET"
                        else EventCategory.LOCAL_SURGE
                    ),
                    event_name=f"{model.league}: {model.match_name}"[:160],
                    intensity_score=model.impact_score,
                    starts_at_utc=model.starts_at_utc,
                    ends_at_utc=model.ends_at_utc,
                    is_city_wide=True,
                )
                publisher.publish_model(EVENTS_TOPIC, key=local_evt.city_id.value, model=local_evt)
                mirrored_events += 1
        except Exception as exc:
            publisher.publish_dlq(SPORTS_TOPIC, "sports_schedule_poller", exc, item)
            dlq_count += 1

    publisher.flush()
    logger.info(
        "Sports schedule poll complete: published=%d, mirrored_events=%d, dlq=%d",
        published,
        mirrored_events,
        dlq_count,
    )
    return {"published": published, "mirrored_events": mirrored_events, "dlq": dlq_count}


def run_forever(shutdown: GracefulShutdown | None = None, once: bool = False) -> None:
    coord = shutdown or GracefulShutdown()
    coord.register()
    interval_sec = int(os.getenv("SPORTS_POLL_INTERVAL_SEC", "1800"))
    publisher = KafkaEventPublisher(client_id="geosurge-sports-poller")

    try:
        while not coord.is_stopping:
            poll_once(publisher)
            if once:
                break
            coord.sleep(interval_sec)
    finally:
        publisher.flush(timeout=10.0)
        logger.info("Sports schedule poller stopped cleanly.")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser(description="GeoSurge Official Sports Match Schedule Poller")
    parser.add_argument("--once", action="store_true", help="Poll once and exit")
    args = parser.parse_args()
    run_forever(once=args.once)


if __name__ == "__main__":
    main()
