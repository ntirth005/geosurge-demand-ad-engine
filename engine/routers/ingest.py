"""Plug-and-play POS order webhook ingestion & live dark-store capacity telemetry."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from sqlalchemy.ext.asyncio import AsyncSession

from engine.config import EngineSettings, get_settings
from engine.db.analytics_repo import AnalyticsRepository
from engine.db.models import PinCodeState
from engine.db.postgres import get_db_session
from engine.security import require_api_write_key, verify_vendor_pos_request
from engine.services.assortment_service import (
    record_live_clickstream_override,
    record_live_wms_override,
)
from shared import load_pincodes_by_code
from shared.pos_adapters import POSAdapterError, normalize_pos_payload
from shared.schemas import (
    ClickstreamIngestRequest,
    StoreCapacityIngest,
    WmsInventoryIngestRequest,
)

logger = logging.getLogger("geosurge.engine.ingest")

router = APIRouter(prefix="/api/v1/ingest", tags=["Ingestion"])

_kafka_producer: Any | None = None


def _get_kafka_producer(bootstrap_servers: str) -> Any | None:
    """Lazily initialize `confluent_kafka.Producer` when available."""
    global _kafka_producer
    if _kafka_producer is not None:
        return _kafka_producer
    try:
        from confluent_kafka import Producer

        _kafka_producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "acks": "all",
                "linger.ms": 5,
            }
        )
        return _kafka_producer
    except ImportError:
        return None


def flush_ingest_producer(timeout_sec: float = 5.0) -> None:
    """Flush buffered Kafka messages during FastAPI graceful shutdown."""
    if _kafka_producer is not None:
        _kafka_producer.flush(timeout_sec)


@router.post("/orders", status_code=status.HTTP_202_ACCEPTED)
async def ingest_pos_orders(
    request: Request,
    source: str = Query(default="native"),
    session: AsyncSession = Depends(get_db_session),
    settings: EngineSettings = Depends(get_settings),
) -> dict[str, Any]:
    """Normalize Native/Shopify/Petpooja/UrbanPiper orders into `OrderEvent` stream."""
    raw_body = await request.body()
    verify_vendor_pos_request(
        source=source, raw_body=raw_body, request=request, settings=settings
    )

    try:
        parsed = json.loads(raw_body.decode("utf-8"))
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Invalid JSON payload: {exc}",
        ) from exc

    items: list[dict[str, Any]]
    if isinstance(parsed, dict) and isinstance(parsed.get("orders"), list):
        items = parsed["orders"]
    elif isinstance(parsed, list):
        items = parsed
    elif isinstance(parsed, dict):
        items = [parsed]
    else:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Payload must be a JSON order object or list of orders.",
        )

    normalized_events = []
    for item in items:
        try:
            normalized_events.append(normalize_pos_payload(source=source, payload=item))
        except POSAdapterError as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc)
            ) from exc

    repo = AnalyticsRepository(settings)
    if settings.deployment_mode == "cloud_lite" or settings.analytics_backend == "postgres":
        for evt in normalized_events:
            await repo.record_hot_order_postgres(
                session,
                city_id=evt.city_id.value,
                pin_code=evt.pin_code,
                cohort=evt.cohort.value,
                event_ts_utc=evt.event_ts_utc,
                order_value_inr=evt.order_value_inr,
                active_ad_multiplier=evt.active_ad_multiplier,
            )
        await session.commit()
    else:
        producer = _get_kafka_producer(settings.kafka_bootstrap_servers)
        if producer is not None:
            for evt in normalized_events:
                producer.produce(
                    "orders.pos.stream",
                    key=evt.pin_code.encode("utf-8"),
                    value=evt.model_dump_json().encode("utf-8"),
                )
            producer.flush(2.0)
        else:
            logger.warning("confluent_kafka unavailable; skipping Kafka publish in ingest/orders")

    return {
        "ingested_count": len(normalized_events),
        "order_ids": [evt.order_id for evt in normalized_events],
    }


@router.post("/store-capacity", dependencies=[Depends(require_api_write_key)])
async def ingest_store_capacity(
    payload: StoreCapacityIngest,
    session: AsyncSession = Depends(get_db_session),
) -> dict[str, Any]:
    """Update dark-store utilization, rider ETA, and unserviceable flag (`capacity_updated_at_utc`)."""
    state = await session.get(PinCodeState, payload.pin_code)
    if state is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Pin code {payload.pin_code} is not registered.",
        )

    now_utc = datetime.now(timezone.utc)
    if payload.utilization_pct is not None:
        state.live_capacity_utilization_pct = Decimal(f"{payload.utilization_pct:.2f}")
    if payload.rider_eta_min is not None:
        state.live_rider_eta_min = int(payload.rider_eta_min)
    if payload.is_unserviceable is not None:
        state.is_store_unserviceable = bool(payload.is_unserviceable)
    state.capacity_updated_at_utc = now_utc
    state.updated_at_utc = now_utc

    await session.commit()
    return {
        "pin_code": state.pin_code,
        "capacity_updated_at_utc": now_utc.isoformat(),
    }


@router.post("/wms-inventory", dependencies=[Depends(require_api_write_key)])
async def ingest_wms_inventory(
    payload: WmsInventoryIngestRequest,
    settings: EngineSettings = Depends(get_settings),
) -> dict[str, Any]:
    """Ingest live dark-store WMS SKU inventory snapshot to gate ad promotions."""
    if payload.pin_code not in load_pincodes_by_code():
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Pin code {payload.pin_code} is not registered.",
        )

    now_utc = datetime.now(timezone.utc)
    items_dicts = [item.model_dump() for item in payload.items]
    updated_count = record_live_wms_override(
        payload.pin_code,
        items_dicts,
        source=payload.source,
        now_utc=now_utc,
    )

    if settings.deployment_mode == "full":
        producer = _get_kafka_producer(settings.kafka_bootstrap_servers)
        if producer is not None:
            for item in items_dicts:
                producer.produce(
                    "signals.wms.inventory",
                    key=payload.pin_code.encode("utf-8"),
                    value=json.dumps(
                        {
                            "pin_code": payload.pin_code,
                            "updated_at_utc": now_utc.isoformat(),
                            "source": payload.source,
                            **item,
                        }
                    ).encode("utf-8"),
                )
            producer.flush(2.0)

    return {
        "pin_code": payload.pin_code,
        "updated_skus": updated_count,
        "updated_at_utc": now_utc.isoformat(),
    }


@router.post("/clickstream", dependencies=[Depends(require_api_write_key)])
async def ingest_clickstream_signals(
    payload: ClickstreamIngestRequest,
    settings: EngineSettings = Depends(get_settings),
) -> dict[str, Any]:
    """Ingest live mobile/web app search velocity & clickstream logs for a pin code."""
    if payload.pin_code not in load_pincodes_by_code():
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Pin code {payload.pin_code} is not registered.",
        )

    now_utc = datetime.now(timezone.utc)
    body = payload.model_dump(mode="json")
    record_live_clickstream_override(payload.pin_code, body, now_utc=now_utc)

    if settings.deployment_mode == "full":
        producer = _get_kafka_producer(settings.kafka_bootstrap_servers)
        if producer is not None:
            producer.produce(
                "signals.app.clickstream",
                key=payload.pin_code.encode("utf-8"),
                value=json.dumps({**body, "event_ts_utc": now_utc.isoformat()}).encode("utf-8"),
            )
            producer.flush(2.0)

    return {
        "pin_code": payload.pin_code,
        "window_minutes": payload.window_minutes,
        "ingested_at_utc": now_utc.isoformat(),
    }
