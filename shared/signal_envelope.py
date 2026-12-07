"""Canonical versioned Signal Envelope (v1.0), Connector Registry & Data-Driven 7-Pillar Scorer.

Implemented strictly on Python 3.11+ stdlib so it is shared without heavy runtime dependencies
across all 11 isolated Docker connector containers (`ingestion/`), PySpark lakehouse jobs
(`lakehouse/`), FastAPI serving (`engine/`), the local preview bridge (`scripts/preview_server.py`),
and unit tests (`tests/`).
"""

from __future__ import annotations

import json
import math
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")

SIGNAL_SCHEMA_VERSION = "1.0"

VALID_SOURCE_TAGS: tuple[str, ...] = (
    "LIVE_WEB",
    "CALENDAR_GEO",
    "LIVE_DOCKER_ML",
    "LIVE_DOCKER_OPS",
    "CAUSAL_SYNTHETIC",
)

CANONICAL_SECTIONS: tuple[str, ...] = (
    "HOT_FOOD_BEVERAGE",
    "COLD_DRINKS_ICE_CREAM",
    "RAINWEAR_UMBRELLA",
    "AIR_CARE_HEALTH",
    "SNACKS_PARTY",
    "GROCERY_ESSENTIALS",
    "PERSONAL_CARE_GROOMING",
    "PHARMA_OTC_WELLNESS",
    "ELECTRONICS_ACCESSORIES",
    "CLEANING_HOUSEHOLD",
    "BABY_PET_CARE",
    "SEASONAL_FESTIVAL_GIFTING",
    "BREAKFAST_DAIRY_RTE",
)

# Authoritative 11-container isolated micro-connector fleet (replaces monolithic geosurge-ingestion)
CONNECTOR_REGISTRY: tuple[dict[str, Any], ...] = (
    {
        "connector_id": "weather",
        "container_name": "geosurge-connector-weather",
        "status_type": "UPGRADED_LEGACY",
        "archetype": "Scheduled Batched REST Pull",
        "provider": "Open-Meteo Forecast + Past-7d + Air Quality",
        "kafka_topics": ["weather.raw.hourly", "signals.weather.momentum"],
        "cadence_sec": 900,
        "cadence_label": "15 min",
        "half_life_minutes": 180,
        "source_tag": "LIVE_WEB",
        "pillar_id": "weather_momentum",
        "pillar_label": "1. Weather Momentum & 7-Day Anomaly",
        "mem_limit": "192m",
    },
    {
        "connector_id": "civic-news",
        "container_name": "geosurge-connector-civic-news",
        "status_type": "NEW",
        "archetype": "Unstructured RSS + LRU Dedup + NLP Classifier",
        "provider": "Google News India Metro RSS (Outages, Floods, Bandh, Flu)",
        "kafka_topics": ["signals.disruptions.news"],
        "cadence_sec": 600,
        "cadence_label": "10 min",
        "half_life_minutes": 240,
        "source_tag": "LIVE_WEB",
        "pillar_id": "civic_disruption",
        "pillar_label": "2. Local Disruptions, Outages & Health",
        "mem_limit": "192m",
    },
    {
        "connector_id": "search-trends",
        "container_name": "geosurge-connector-search-trends",
        "status_type": "NEW",
        "archetype": "Demand Intelligence RSS + Section Taxonomy Mapper",
        "provider": "Google Trends Daily Rising RSS (geo=IN)",
        "kafka_topics": ["signals.search.trends"],
        "cadence_sec": 1200,
        "cadence_label": "20 min",
        "half_life_minutes": 360,
        "source_tag": "LIVE_WEB",
        "pillar_id": "search_trends",
        "pillar_label": "3. Rising Consumer Intent & Search Demand",
        "mem_limit": "192m",
    },
    {
        "connector_id": "market-pulse",
        "container_name": "geosurge-connector-market-pulse",
        "status_type": "NEW",
        "archetype": "High-Frequency Competitive ETA & Ad CPM Telemetry",
        "provider": "Causal Rival ETA Lockout & Meta/Google CPM Auction Pulse",
        "kafka_topics": ["signals.market.competition"],
        "cadence_sec": 120,
        "cadence_label": "2 min",
        "half_life_minutes": 20,
        "source_tag": "CAUSAL_SYNTHETIC",
        "pillar_id": "market_competition",
        "pillar_label": "4. Competitive Rival ETA & Ad CPM Auction",
        "mem_limit": "192m",
    },
    {
        "connector_id": "sports",
        "container_name": "geosurge-connector-sports",
        "status_type": "MIGRATED_LEGACY",
        "archetype": "External Schedule Pull Connector",
        "provider": "CricketData / TheSportsDB / Curated IPL & ISL Calendar",
        "kafka_topics": ["signals.sports.schedule"],
        "cadence_sec": 1800,
        "cadence_label": "30 min",
        "half_life_minutes": 180,
        "source_tag": "LIVE_WEB",
        "pillar_id": "search_trends",
        "pillar_label": "3. Rising Consumer Intent & Search Demand",
        "mem_limit": "192m",
    },
    {
        "connector_id": "traffic",
        "container_name": "geosurge-connector-traffic",
        "status_type": "MIGRATED_LEGACY",
        "archetype": "Geospatial Corridor Congestion & Rider ETA Pull",
        "provider": "TomTom v4 / HERE v7 / IST Corridor Congestion Model",
        "kafka_topics": ["signals.road.traffic"],
        "cadence_sec": 300,
        "cadence_label": "5 min",
        "half_life_minutes": 30,
        "source_tag": "LIVE_WEB",
        "pillar_id": "supply_circuit_breaker",
        "pillar_label": "7. Dark-Store Supply & ETA Circuit Breaker",
        "mem_limit": "192m",
    },
    {
        "connector_id": "events",
        "container_name": "geosurge-connector-events",
        "status_type": "MIGRATED_LEGACY",
        "archetype": "Cultural / Festival / Payday / IPL Calendar Producer",
        "provider": "Nager.Date IN Holidays + Cultural/Payday/IST Calendar",
        "kafka_topics": ["events.local.feed"],
        "cadence_sec": 3600,
        "cadence_label": "60 min",
        "half_life_minutes": 720,
        "source_tag": "CALENDAR_GEO",
        "pillar_id": "calendar_archetype",
        "pillar_label": "6. Pin-Code Archetype x IST Calendar & POIs",
        "mem_limit": "192m",
    },
    {
        "connector_id": "pois",
        "container_name": "geosurge-connector-pois",
        "status_type": "MIGRATED_LEGACY",
        "archetype": "Geospatial Map POI Pull",
        "provider": "OpenStreetMap Overpass API (Malls, Offices, Hospitals, Campuses)",
        "kafka_topics": ["signals.nearby.pois"],
        "cadence_sec": 21600,
        "cadence_label": "6 hours",
        "half_life_minutes": 1440,
        "source_tag": "LIVE_WEB",
        "pillar_id": "calendar_archetype",
        "pillar_label": "6. Pin-Code Archetype x IST Calendar & POIs",
        "mem_limit": "192m",
    },
    {
        "connector_id": "pos",
        "container_name": "geosurge-connector-pos",
        "status_type": "MIGRATED_LEGACY",
        "archetype": "Operational Checkout Stream (Production CDC Contract)",
        "provider": "POS Order Velocity Feed -> Counterfactual LightGBM + SHAP",
        "kafka_topics": ["orders.pos.stream"],
        "cadence_sec": 5,
        "cadence_label": "5 sec",
        "half_life_minutes": 15,
        "source_tag": "LIVE_DOCKER_OPS",
        "pillar_id": "counterfactual_ml",
        "pillar_label": "5. Counterfactual ML Demand Surge (LightGBM + SHAP)",
        "mem_limit": "192m",
    },
    {
        "connector_id": "wms",
        "container_name": "geosurge-connector-wms",
        "status_type": "MIGRATED_LEGACY",
        "archetype": "Dark-Store Inventory Feed (WMS CDC Contract)",
        "provider": "Dark-Store SKU Stock Cover, Expiry & Dispatch SLA",
        "kafka_topics": ["signals.wms.inventory"],
        "cadence_sec": 30,
        "cadence_label": "30 sec",
        "half_life_minutes": 30,
        "source_tag": "LIVE_DOCKER_OPS",
        "pillar_id": "supply_circuit_breaker",
        "pillar_label": "7. Dark-Store Supply & ETA Circuit Breaker",
        "mem_limit": "192m",
    },
    {
        "connector_id": "clickstream",
        "container_name": "geosurge-connector-clickstream",
        "status_type": "MIGRATED_LEGACY",
        "archetype": "Mobile App Event Gateway (Segment/Snowplow Pattern)",
        "provider": "Live App Search Velocity, Zero-Result Misses & Cart Signals",
        "kafka_topics": ["signals.app.clickstream"],
        "cadence_sec": 10,
        "cadence_label": "10 sec",
        "half_life_minutes": 25,
        "source_tag": "LIVE_DOCKER_OPS",
        "pillar_id": "search_trends",
        "pillar_label": "3. Rising Consumer Intent & Search Demand",
        "mem_limit": "192m",
    },
)

PILLAR_METADATA: dict[str, dict[str, Any]] = {
    "weather_momentum": {
        "order": 1,
        "label": "Weather Momentum & 7-Day Anomaly",
        "connector_name": "geosurge-connector-weather",
        "kafka_topic": "signals.weather.momentum",
        "default_source_tag": "LIVE_WEB",
        "weight": 1.0,
    },
    "civic_disruption": {
        "order": 2,
        "label": "Local Disruptions, Outages & Health",
        "connector_name": "geosurge-connector-civic-news",
        "kafka_topic": "signals.disruptions.news",
        "default_source_tag": "LIVE_WEB",
        "weight": 1.05,
    },
    "search_trends": {
        "order": 3,
        "label": "Rising Consumer Intent & Search Demand",
        "connector_name": "geosurge-connector-search-trends",
        "kafka_topic": "signals.search.trends",
        "default_source_tag": "LIVE_WEB",
        "weight": 0.95,
    },
    "market_competition": {
        "order": 4,
        "label": "Competitive Rival ETA & Ad CPM Auction",
        "connector_name": "geosurge-connector-market-pulse",
        "kafka_topic": "signals.market.competition",
        "default_source_tag": "CAUSAL_SYNTHETIC",
        "weight": 0.90,
    },
    "counterfactual_ml": {
        "order": 5,
        "label": "Counterfactual ML Demand Surge (LightGBM)",
        "connector_name": "geosurge-connector-pos",
        "kafka_topic": "orders.pos.stream",
        "default_source_tag": "LIVE_DOCKER_ML",
        "weight": 0.95,
    },
    "calendar_archetype": {
        "order": 6,
        "label": "Pin-Code Archetype x IST Calendar & POIs",
        "connector_name": "geosurge-connector-events",
        "kafka_topic": "events.local.feed",
        "default_source_tag": "CALENDAR_GEO",
        "weight": 0.85,
    },
    "supply_circuit_breaker": {
        "order": 7,
        "label": "Dark-Store Supply & ETA Circuit Breaker",
        "connector_name": "geosurge-connector-wms",
        "kafka_topic": "signals.wms.inventory",
        "default_source_tag": "LIVE_DOCKER_OPS",
        "weight": 1.0,
    },
}


def parse_utc_timestamp(ts_value: str | datetime) -> datetime:
    """Parse ISO-8601 string or datetime into an aware UTC datetime."""
    if isinstance(ts_value, datetime):
        return ts_value.replace(tzinfo=UTC) if ts_value.tzinfo is None else ts_value.astimezone(UTC)
    cleaned = str(ts_value).strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    dt = datetime.fromisoformat(cleaned)
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


@dataclass
class SignalEnvelope:
    """Versioned v1.0 canonical envelope for all Kafka `signals.*` topics."""

    event_ts_utc: str
    ingested_at_utc: str
    expires_at_utc: str
    half_life_minutes: int
    connector_name: str
    kafka_topic: str
    signal_pillar: str
    event_key: str
    city_id: str
    pin_code: str
    data_source: str
    source_tag: str
    severity_score: float
    numeric_value: float
    numeric_unit: str
    headline_summary: str
    affected_sections: list[str]
    section_deltas_json: str
    confidence: float
    raw_json: str
    schema_version: str = SIGNAL_SCHEMA_VERSION
    event_id: str = field(default_factory=lambda: str(uuid4()))

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), default=str)

    def parsed_section_deltas(self) -> dict[str, float]:
        try:
            raw = json.loads(self.section_deltas_json) if self.section_deltas_json else {}
            if not isinstance(raw, dict):
                return {}
            return {str(k): float(v) for k, v in raw.items() if isinstance(v, (int, float))}
        except (ValueError, TypeError):
            return {}


def build_signal_envelope(
    *,
    connector_name: str,
    kafka_topic: str,
    signal_pillar: str,
    event_key: str,
    city_id: str,
    pin_code: str,
    data_source: str,
    source_tag: str,
    severity_score: float,
    numeric_value: float,
    numeric_unit: str,
    headline_summary: str,
    section_deltas: dict[str, float],
    confidence: float = 0.85,
    half_life_minutes: int = 180,
    ttl_minutes: int | None = None,
    event_ts_utc: datetime | None = None,
    ingested_at_utc: datetime | None = None,
    raw_payload: Any = None,
) -> SignalEnvelope:
    """Construct and validate a versioned v1.0 SignalEnvelope."""
    now_utc = (ingested_at_utc or datetime.now(UTC)).astimezone(UTC)
    obs_utc = (event_ts_utc or now_utc).astimezone(UTC)
    effective_half_life = max(5, int(half_life_minutes))
    effective_ttl = max(effective_half_life, int(ttl_minutes if ttl_minutes is not None else effective_half_life * 3))
    expires_utc = obs_utc + timedelta(minutes=effective_ttl)

    cleaned_deltas = {
        str(k): round(float(v), 2)
        for k, v in section_deltas.items()
        if str(k) in CANONICAL_SECTIONS and abs(float(v)) > 0.0
    }
    affected = sorted(cleaned_deltas.keys(), key=lambda sec: -abs(cleaned_deltas[sec]))
    raw_str = raw_payload if isinstance(raw_payload, str) else json.dumps(raw_payload or {}, default=str)

    envelope = SignalEnvelope(
        schema_version=SIGNAL_SCHEMA_VERSION,
        event_id=str(uuid4()),
        event_ts_utc=obs_utc.isoformat(),
        ingested_at_utc=now_utc.isoformat(),
        expires_at_utc=expires_utc.isoformat(),
        half_life_minutes=effective_half_life,
        connector_name=connector_name.strip(),
        kafka_topic=kafka_topic.strip(),
        signal_pillar=signal_pillar.strip(),
        event_key=event_key.strip(),
        city_id=city_id.strip().upper(),
        pin_code=pin_code.strip(),
        data_source=data_source.strip(),
        source_tag=source_tag.strip().upper(),
        severity_score=round(min(1.0, max(0.0, float(severity_score))), 4),
        numeric_value=round(float(numeric_value), 3),
        numeric_unit=numeric_unit.strip(),
        headline_summary=headline_summary.strip()[:280],
        affected_sections=affected,
        section_deltas_json=json.dumps(cleaned_deltas, sort_keys=True),
        confidence=round(min(1.0, max(0.05, float(confidence))), 3),
        raw_json=raw_str[:6000],
    )
    validate_signal_envelope(envelope)
    return envelope


def validate_signal_envelope(envelope: SignalEnvelope | dict[str, Any]) -> None:
    """Enforce strict v1.0 schema contract before Kafka publish or ClickHouse upsert."""
    data = envelope.to_dict() if isinstance(envelope, SignalEnvelope) else envelope
    required_str = (
        "schema_version",
        "event_id",
        "event_ts_utc",
        "ingested_at_utc",
        "expires_at_utc",
        "connector_name",
        "kafka_topic",
        "signal_pillar",
        "event_key",
        "city_id",
        "pin_code",
        "data_source",
        "source_tag",
        "numeric_unit",
        "headline_summary",
    )
    for key in required_str:
        val = data.get(key)
        if not isinstance(val, str) or not val.strip():
            raise ValueError(f"SignalEnvelope missing required non-empty string field '{key}'")

    if data["source_tag"] not in VALID_SOURCE_TAGS:
        raise ValueError(f"Invalid source_tag '{data['source_tag']}'; expected one of {VALID_SOURCE_TAGS}")

    sev = float(data["severity_score"])
    if not (0.0 <= sev <= 1.0):
        raise ValueError(f"severity_score out of [0, 1] bounds: {sev}")

    conf = float(data["confidence"])
    if not (0.0 <= conf <= 1.0):
        raise ValueError(f"confidence out of [0, 1] bounds: {conf}")

    hl = int(data["half_life_minutes"])
    if hl <= 0:
        raise ValueError(f"half_life_minutes must be positive, got {hl}")

    obs_ts = parse_utc_timestamp(data["event_ts_utc"])
    exp_ts = parse_utc_timestamp(data["expires_at_utc"])
    if exp_ts <= obs_ts:
        raise ValueError("expires_at_utc must be strictly after event_ts_utc")

    deltas = json.loads(data.get("section_deltas_json") or "{}")
    if not isinstance(deltas, dict):
        raise ValueError("section_deltas_json must serialize a JSON object")


def compute_decay_factor(
    *,
    event_ts_utc: str | datetime,
    half_life_minutes: int,
    expires_at_utc: str | datetime,
    now_utc: datetime | None = None,
) -> tuple[float, float]:
    """Return `(decay_factor_0_to_1, age_minutes)` using exponential half-life decay + hard expiry."""
    ref = (now_utc or datetime.now(UTC)).astimezone(UTC)
    obs = parse_utc_timestamp(event_ts_utc)
    exp = parse_utc_timestamp(expires_at_utc)

    age_minutes = max(0.0, (ref - obs).total_seconds() / 60.0)
    if ref >= exp:
        return 0.0, round(age_minutes, 1)

    hl = max(1.0, float(half_life_minutes))
    factor = math.pow(0.5, age_minutes / hl)
    return round(min(1.0, max(0.0, factor)), 4), round(age_minutes, 1)


def build_calendar_archetype_envelope(
    *,
    pin_code: str,
    city_id: str,
    zone_name: str,
    now_utc: datetime,
) -> SignalEnvelope:
    """Deterministic Pillar 6 (Pin-Code Archetype x IST Daypart + Payday/Weekend Calendar)."""
    ts_ist = now_utc.astimezone(IST)
    ist_hour = ts_ist.hour
    day_of_month = ts_ist.day
    is_weekend = ts_ist.weekday() >= 5
    is_payday = 1 <= day_of_month <= 5

    zone_lower = zone_name.lower()
    if any(k in zone_lower for k in ("whitefield", "electronic", "bellandur", "bkc", "cyber", "gurugram", "hitech", "koramangala", "powai")):
        archetype = "IT_CORRIDOR"
    elif any(k in zone_lower for k in ("north campus", "hauz", "btm", "hsr", "indiranagar", "bandra")):
        archetype = "YOUNG_URBAN_HUB"
    else:
        archetype = "RESIDENTIAL_FAMILY"

    deltas: dict[str, float] = {}
    summary_parts: list[str] = [f"{archetype.replace('_', ' ').title()} · {ts_ist.strftime('%H:%M')} IST"]

    if 6 <= ist_hour <= 10:
        deltas["BREAKFAST_DAIRY_RTE"] = 14.5 if archetype != "RESIDENTIAL_FAMILY" else 11.5
        deltas["GROCERY_ESSENTIALS"] = 10.5
        summary_parts.append("Morning breakfast & dairy rush")
    elif 11 <= ist_hour <= 15:
        deltas["COLD_DRINKS_ICE_CREAM"] = 10.0
        deltas["GROCERY_ESSENTIALS"] = 8.5
        summary_parts.append("Midday hydration & lunch prep")
    elif 16 <= ist_hour <= 19:
        deltas["HOT_FOOD_BEVERAGE"] = 12.0
        deltas["SNACKS_PARTY"] = 10.5 if archetype in ("IT_CORRIDOR", "YOUNG_URBAN_HUB") else 8.0
        summary_parts.append("Evening chai & commute snacking")
    else:
        deltas["SNACKS_PARTY"] = 15.5 if (is_weekend or archetype != "RESIDENTIAL_FAMILY") else 11.0
        deltas["COLD_DRINKS_ICE_CREAM"] = 9.5
        summary_parts.append("Late-evening cravings & watch-party window")

    if is_payday:
        deltas["SEASONAL_FESTIVAL_GIFTING"] = deltas.get("SEASONAL_FESTIVAL_GIFTING", 0.0) + 7.5
        deltas["PERSONAL_CARE_GROOMING"] = deltas.get("PERSONAL_CARE_GROOMING", 0.0) + 6.5
        deltas["GROCERY_ESSENTIALS"] = deltas.get("GROCERY_ESSENTIALS", 0.0) + 6.0
        summary_parts.append("Payday window (1st–5th) premium & bulk lift")
    if is_weekend:
        deltas["SNACKS_PARTY"] = deltas.get("SNACKS_PARTY", 0.0) + 6.5
        deltas["CLEANING_HOUSEHOLD"] = deltas.get("CLEANING_HOUSEHOLD", 0.0) + 5.0
        summary_parts.append("Weekend hosting boost")

    severity = min(1.0, 0.45 + (0.2 if is_payday else 0.0) + (0.18 if is_weekend else 0.0))
    return build_signal_envelope(
        connector_name="geosurge-connector-events",
        kafka_topic="events.local.feed",
        signal_pillar="calendar_archetype",
        event_key=f"{archetype.lower()}_h{ist_hour:02d}",
        city_id=city_id,
        pin_code=pin_code,
        data_source="calendar_geo:ist_archetype_payday",
        source_tag="CALENDAR_GEO",
        severity_score=severity,
        numeric_value=float(ist_hour),
        numeric_unit="ist_hour",
        headline_summary=" — ".join(summary_parts),
        section_deltas=deltas,
        confidence=0.92,
        half_life_minutes=720,
        event_ts_utc=now_utc,
        ingested_at_utc=now_utc,
        raw_payload={
            "archetype": archetype,
            "ist_hour": ist_hour,
            "is_payday": is_payday,
            "is_weekend": is_weekend,
        },
    )


def build_counterfactual_ml_envelope(
    *,
    pin_code: str,
    city_id: str,
    spike_score: float,
    exogenous_lift_pct: float,
    primary_category_hint: str,
    primary_driver: str,
    now_utc: datetime,
) -> SignalEnvelope:
    """Pillar 5 envelope wrapping GeoSurge's 30-feature Counterfactual LightGBM + SHAP Spike Score."""
    norm_spike = min(1.0, max(0.0, float(spike_score) / 100.0))
    primary_pts = round(max(4.0, norm_spike * 24.0), 2)
    target_sec = primary_category_hint if primary_category_hint in CANONICAL_SECTIONS else "GROCERY_ESSENTIALS"
    deltas = {target_sec: primary_pts}
    if norm_spike >= 0.55 and target_sec != "SNACKS_PARTY":
        deltas["SNACKS_PARTY"] = round(primary_pts * 0.35, 2)

    return build_signal_envelope(
        connector_name="geosurge-connector-pos",
        kafka_topic="orders.pos.stream",
        signal_pillar="counterfactual_ml",
        event_key="lgbm_counterfactual_spike",
        city_id=city_id,
        pin_code=pin_code,
        data_source="clickhouse:gold_demand_scores_lgbm",
        source_tag="LIVE_DOCKER_ML",
        severity_score=norm_spike,
        numeric_value=round(float(spike_score), 1),
        numeric_unit="spike_score_0_100",
        headline_summary=(
            f"Counterfactual LightGBM Spike Score {spike_score:.1f}/100 "
            f"(+{exogenous_lift_pct:.1f}% exogenous lift vs. zero-ad baseline · driver: {primary_driver})"
        ),
        section_deltas=deltas,
        confidence=0.90,
        half_life_minutes=60,
        event_ts_utc=now_utc,
        ingested_at_utc=now_utc,
        raw_payload={
            "spike_score": spike_score,
            "exogenous_lift_pct": exogenous_lift_pct,
            "primary_driver": primary_driver,
        },
    )


def build_supply_circuit_breaker_envelope(
    *,
    pin_code: str,
    city_id: str,
    stock_cover_pct_by_section: dict[str, float],
    dark_store_eta_min: float,
    now_utc: datetime,
) -> SignalEnvelope:
    """Pillar 7 economic guardrail: penalizes/vetoes sections under 20% stock cover or ETA > 35m."""
    deltas: dict[str, float] = {}
    vetoed_sections: list[str] = []

    for sec, cover_pct in stock_cover_pct_by_section.items():
        if sec not in CANONICAL_SECTIONS:
            continue
        if cover_pct < 20.0:
            deltas[sec] = -60.0
            vetoed_sections.append(sec)
        elif cover_pct < 40.0:
            deltas[sec] = -10.0
        elif cover_pct >= 75.0:
            deltas[sec] = 3.5

    eta_breach = dark_store_eta_min > 35.0
    if eta_breach:
        # Penalize fragile / perishable / high-urgency categories during rider overload
        for fragile in ("COLD_DRINKS_ICE_CREAM", "HOT_FOOD_BEVERAGE", "BREAKFAST_DAIRY_RTE"):
            deltas[fragile] = min(deltas.get(fragile, 0.0), -22.0)

    if vetoed_sections or eta_breach:
        reasons: list[str] = []
        if vetoed_sections:
            reasons.append(f"Stock <20% veto on {', '.join(vetoed_sections[:2])}")
        if eta_breach:
            reasons.append(f"Dark-store rider ETA {dark_store_eta_min:.0f} min > 35m SLA cap")
        headline = "CIRCUIT BREAKER ACTIVE: " + " · ".join(reasons)
        severity = 0.95
    else:
        min_cover = min(stock_cover_pct_by_section.values()) if stock_cover_pct_by_section else 82.0
        headline = f"Fulfillment Nominal: {dark_store_eta_min:.0f} min dark-store ETA · min section cover {min_cover:.0f}%"
        severity = 0.20

    return build_signal_envelope(
        connector_name="geosurge-connector-wms",
        kafka_topic="signals.wms.inventory",
        signal_pillar="supply_circuit_breaker",
        event_key="wms_eta_circuit_breaker",
        city_id=city_id,
        pin_code=pin_code,
        data_source="live_ops:wms_and_traffic_guardrail",
        source_tag="LIVE_DOCKER_OPS",
        severity_score=severity,
        numeric_value=round(float(dark_store_eta_min), 1),
        numeric_unit="eta_mins",
        headline_summary=headline,
        section_deltas=deltas,
        confidence=0.98,
        half_life_minutes=30,
        event_ts_utc=now_utc,
        ingested_at_utc=now_utc,
        raw_payload={
            "dark_store_eta_min": dark_store_eta_min,
            "vetoed_sections": vetoed_sections,
            "eta_breach": eta_breach,
        },
    )


def score_seven_pillar_signals(
    *,
    pin_code: str,
    city_id: str,
    envelopes: list[SignalEnvelope],
    now_utc: datetime | None = None,
    base_section_scores: dict[str, float] | None = None,
    active_overrides: list[str] | None = None,
) -> dict[str, Any]:
    """Data-driven, time-decaying 7-pillar (+ auto-discovered custom pillars) section scorer.

    Any future Kafka topic matching `signals.*` that emits valid `SignalEnvelope` records
    with `section_deltas_json` + `half_life_minutes` + `expires_at_utc` is automatically
    time-decayed, blended into section rankings, and surfaced in the waterfall with ZERO
    code edits to this scorer.
    """
    ref = (now_utc or datetime.now(UTC)).astimezone(UTC)

    section_scores: dict[str, float] = {
        sec: round(float((base_section_scores or {}).get(sec, 12.0)), 2)
        for sec in CANONICAL_SECTIONS
    }
    section_pillar_points: dict[str, dict[str, float]] = {sec: {} for sec in CANONICAL_SECTIONS}

    # Filter relevant envelopes for this pin or city/national broadcast
    relevant: list[SignalEnvelope] = [
        env
        for env in envelopes
        if env.pin_code in (pin_code, "CITY_WIDE", "ALL_IN")
        and env.city_id in (city_id, "ALL", "ALL_IN")
    ]

    # Deduplicate by (signal_pillar, event_key) keeping freshest ingested_at_utc
    latest_by_key: dict[tuple[str, str], SignalEnvelope] = {}
    for env in relevant:
        dedup_k = (env.signal_pillar, env.event_key)
        prev = latest_by_key.get(dedup_k)
        if prev is None or parse_utc_timestamp(env.ingested_at_utc) >= parse_utc_timestamp(prev.ingested_at_utc):
            latest_by_key[dedup_k] = env

    stream_rows: list[dict[str, Any]] = []
    pillar_buckets: dict[str, list[dict[str, Any]]] = {}
    vetoed_sections: set[str] = set()

    for env in latest_by_key.values():
        decay_factor, age_min = compute_decay_factor(
            event_ts_utc=env.event_ts_utc,
            half_life_minutes=env.half_life_minutes,
            expires_at_utc=env.expires_at_utc,
            now_utc=ref,
        )
        pillar_meta = PILLAR_METADATA.get(env.signal_pillar, {})
        pillar_weight = float(pillar_meta.get("weight", 1.0))

        deltas = env.parsed_section_deltas()
        effective_deltas: dict[str, float] = {}
        for sec, raw_pts in deltas.items():
            if sec not in section_scores:
                continue
            # Circuit-breaker vetoes (negative <= -45) apply without dilution while active
            if env.signal_pillar == "supply_circuit_breaker" and raw_pts <= -45.0 and decay_factor > 0.0:
                eff_pts = round(raw_pts, 2)
                vetoed_sections.add(sec)
            else:
                eff_pts = round(raw_pts * decay_factor * pillar_weight, 2)
            effective_deltas[sec] = eff_pts
            section_scores[sec] = round(section_scores[sec] + eff_pts, 2)
            section_pillar_points[sec][env.signal_pillar] = round(
                section_pillar_points[sec].get(env.signal_pillar, 0.0) + eff_pts, 2
            )

        top_target_section = (
            max(effective_deltas.items(), key=lambda kv: abs(kv[1]))[0]
            if effective_deltas
            else (env.affected_sections[0] if env.affected_sections else "GROCERY_ESSENTIALS")
        )
        top_delta = effective_deltas.get(top_target_section, 0.0)

        stream_record = {
            "event_id": env.event_id,
            "schema_version": env.schema_version,
            "connector_name": env.connector_name,
            "kafka_topic": env.kafka_topic,
            "signal_pillar": env.signal_pillar,
            "pillar_label": pillar_meta.get("label", env.signal_pillar.replace("_", " ").title()),
            "event_key": env.event_key,
            "city_id": env.city_id,
            "pin_code": env.pin_code,
            "data_source": env.data_source,
            "source_tag": env.source_tag,
            "severity_score": env.severity_score,
            "numeric_value": env.numeric_value,
            "numeric_unit": env.numeric_unit,
            "headline_summary": env.headline_summary,
            "target_section": top_target_section,
            "top_delta_pts": top_delta,
            "effective_deltas": effective_deltas,
            "decay_pct": round(decay_factor * 100.0, 1),
            "age_minutes": age_min,
            "half_life_minutes": env.half_life_minutes,
            "event_ts_utc": env.event_ts_utc,
            "ingested_at_utc": env.ingested_at_utc,
            "expires_at_utc": env.expires_at_utc,
            "is_expired": decay_factor <= 0.0,
        }
        stream_rows.append(stream_record)
        pillar_buckets.setdefault(env.signal_pillar, []).append(stream_record)

    # Rank sections (clamping floor at 0.0)
    ranked_sections = sorted(
        [
            {
                "sku_category": sec,
                "blended_score": round(min(100.0, max(0.0, score)), 1),
                "raw_score": round(score, 1),
                "is_vetoed": sec in vetoed_sections,
                "pillar_points": section_pillar_points[sec],
            }
            for sec, score in section_scores.items()
        ],
        key=lambda row: (row["is_vetoed"], -row["blended_score"], row["sku_category"]),
    )

    winner = ranked_sections[0]
    runner_up = ranked_sections[1] if len(ranked_sections) > 1 else None
    winner_sec = winner["sku_category"]
    winner_score = winner["blended_score"]

    # Build ordered 7-pillar (+ any auto-discovered custom pillar) waterfall for the winning section
    all_pillar_ids = list(PILLAR_METADATA.keys()) + [
        pid for pid in sorted(pillar_buckets.keys()) if pid not in PILLAR_METADATA
    ]
    waterfall: list[dict[str, Any]] = []
    for idx, pid in enumerate(all_pillar_ids, start=1):
        meta = PILLAR_METADATA.get(
            pid,
            {
                "order": 100 + idx,
                "label": f"Auto-Discovered: {pid.replace('_', ' ').title()}",
                "connector_name": (pillar_buckets.get(pid) or [{}])[0].get("connector_name", f"geosurge-connector-{pid}"),
                "kafka_topic": (pillar_buckets.get(pid) or [{}])[0].get("kafka_topic", f"signals.{pid}"),
                "default_source_tag": (pillar_buckets.get(pid) or [{}])[0].get("source_tag", "LIVE_WEB"),
            },
        )
        events_in_pillar = pillar_buckets.get(pid, [])
        # Pick highest-impact signal for headline summary (prioritizing active circuit-breaker vetoes)
        lead = (
            max(
                events_in_pillar,
                key=lambda e: (
                    1 if min(e["effective_deltas"].values(), default=0.0) <= -45.0 else 0,
                    abs(e["effective_deltas"].get(winner_sec, 0.0)) + abs(e["top_delta_pts"]) * 0.25 + e["severity_score"],
                ),
            )
            if events_in_pillar
            else None
        )
        winner_pts = round(sum(e["effective_deltas"].get(winner_sec, 0.0) for e in events_in_pillar), 1)
        max_any_pts = round(
            max((abs(e["top_delta_pts"]) for e in events_in_pillar), default=0.0),
            1,
        )
        is_veto = pid == "supply_circuit_breaker" and (bool(vetoed_sections) or (lead is not None and lead["severity_score"] >= 0.8))

        waterfall.append(
            {
                "pillar_id": pid,
                "order": meta["order"],
                "label": meta["label"],
                "connector_name": lead["connector_name"] if lead else meta["connector_name"],
                "kafka_topic": lead["kafka_topic"] if lead else meta["kafka_topic"],
                "source_tag": lead["source_tag"] if lead else meta["default_source_tag"],
                "data_source": lead["data_source"] if lead else "standby",
                "headline_summary": lead["headline_summary"] if lead else "No active anomaly detected in current window",
                "numeric_value": lead["numeric_value"] if lead else 0.0,
                "numeric_unit": lead["numeric_unit"] if lead else "none",
                "winner_delta_pts": winner_pts,
                "peak_signal_pts": max_any_pts,
                "decay_pct": lead["decay_pct"] if lead else 100.0,
                "age_minutes": lead["age_minutes"] if lead else 0.0,
                "half_life_minutes": lead["half_life_minutes"] if lead else 60,
                "is_veto": is_veto,
                "is_auto_discovered": pid not in PILLAR_METADATA,
                "event_count": len(events_in_pillar),
            }
        )

    waterfall.sort(key=lambda w: w["order"])
    stream_rows.sort(key=lambda r: (-abs(r["top_delta_pts"]), r["age_minutes"], r["connector_name"]))

    # Compute transparent lift & budget multiplier directly from blended score
    demand_lift_pct = round(min(95.0, max(5.0, (winner_score - 12.0) * 0.92)), 1)
    budget_multiplier = round(min(2.40, max(1.00, 1.0 + (winner_score - 22.0) / 55.0)), 2)

    # Identify deciding pillar (largest positive contributor to winner)
    positive_pillars = [w for w in waterfall if w["winner_delta_pts"] > 0]
    deciding_pillar = (
        max(positive_pillars, key=lambda w: w["winner_delta_pts"])["label"]
        if positive_pillars
        else waterfall[0]["label"]
    )

    return {
        "schema_version": SIGNAL_SCHEMA_VERSION,
        "pin_code": pin_code,
        "city_id": city_id,
        "evaluated_at_utc": ref.isoformat(),
        "winner_section": winner_sec,
        "winner_score": winner_score,
        "runner_up_section": runner_up["sku_category"] if runner_up else None,
        "runner_up_score": runner_up["blended_score"] if runner_up else 0.0,
        "demand_lift_pct": demand_lift_pct,
        "budget_multiplier": budget_multiplier,
        "deciding_pillar": deciding_pillar,
        "circuit_breaker_triggered": bool(vetoed_sections),
        "vetoed_sections": sorted(vetoed_sections),
        "active_overrides": list(active_overrides or []),
        "pillar_waterfall": waterfall,
        "ranked_sections": ranked_sections,
        "stream_events": stream_rows,
        "connector_count": len(CONNECTOR_REGISTRY),
    }
