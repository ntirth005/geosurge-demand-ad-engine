"""Unified stack health probes and Prometheus `/metrics` endpoint."""

from __future__ import annotations

import asyncio
import time
from typing import Any

import httpx
from fastapi import APIRouter, Depends, Request, Response
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from engine.config import EngineSettings, get_settings
from engine.db.analytics_repo import AnalyticsRepository
from engine.db.clickhouse import get_clickhouse_client
from engine.db.postgres import get_db_session
from engine.metrics import LATEST_SCORE_AGE_SECONDS, render_prometheus_metrics
from engine.services.dispatcher import send_alert_webhook

router = APIRouter(tags=["Observability"])


async def _probe_http(url: str, timeout: float = 2.0) -> dict[str, Any]:
    started = time.perf_counter()
    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            resp = await client.get(url)
        latency_ms = int(round((time.perf_counter() - started) * 1000))
        ok = 200 <= resp.status_code < 400
        return {
            "status": "healthy" if ok else "unhealthy",
            "http_status": resp.status_code,
            "latency_ms": latency_ms,
        }
    except Exception as exc:
        return {"status": "unhealthy", "error": str(exc)[:200]}


def _probe_kafka_sync(bootstrap_servers: str) -> dict[str, Any]:
    try:
        from confluent_kafka.admin import AdminClient

        client = AdminClient({"bootstrap.servers": bootstrap_servers, "socket.timeout.ms": 2000})
        md = client.list_topics(timeout=2.0)
        return {
            "status": "healthy",
            "brokers": len(md.brokers),
            "topics": len(md.topics),
        }
    except ImportError:
        return {"status": "unhealthy", "error": "confluent_kafka not installed"}
    except Exception as exc:
        return {"status": "unhealthy", "error": str(exc)[:200]}


def _probe_clickhouse_sync(settings: EngineSettings) -> dict[str, Any]:
    started = time.perf_counter()
    try:
        client = get_clickhouse_client(settings)
        try:
            client.query("SELECT 1")
            hot_cnt = client.query("SELECT count() FROM geosurge_olap.hot_orders_minute").result_rows[0][0]
            latency_ms = int(round((time.perf_counter() - started) * 1000))
            return {
                "status": "healthy",
                "latency_ms": latency_ms,
                "hot_orders_rows": int(hot_cnt),
            }
        finally:
            client.close()
    except Exception as exc:
        return {"status": "unhealthy", "error": str(exc)[:200]}


@router.get("/api/v1/system/health")
async def get_system_health(
    request: Request,
    session: AsyncSession = Depends(get_db_session),
    settings: EngineSettings = Depends(get_settings),
) -> dict[str, Any]:
    """Aggregate real-time health across Postgres, ClickHouse, Kafka, Iceberg, SeaweedFS & Sandbox."""
    is_cloud_lite = settings.deployment_mode == "cloud_lite"

    # 1. PostgreSQL probe
    pg_started = time.perf_counter()
    try:
        await session.execute(text("SELECT 1"))
        pg_health: dict[str, Any] = {
            "status": "healthy",
            "latency_ms": int(round((time.perf_counter() - pg_started) * 1000)),
        }
    except Exception as exc:
        pg_health = {"status": "unhealthy", "error": str(exc)[:200]}

    # 2. Ad Sandbox probe
    if settings.cloud_lite_embed_sandbox and getattr(request.app.state, "embedded_sandbox_app", None):
        sandbox_health: dict[str, Any] = {"status": "healthy", "mode": "embedded"}
    else:
        sandbox_health = await _probe_http(f"{settings.ad_sandbox_url.rstrip('/')}/sandbox/health")

    # 3. ClickHouse / Lakehouse / Kafka probes (skipped cleanly in cloud_lite)
    if settings.analytics_backend == "postgres":
        ch_health: dict[str, Any] = {"status": "skipped", "reason": "analytics_backend=postgres"}
    else:
        ch_health = await asyncio.to_thread(_probe_clickhouse_sync, settings)

    if is_cloud_lite:
        skipped = {"status": "skipped", "reason": "cloud_lite_mode"}
        kafka_health = dict(skipped)
        iceberg_health = dict(skipped)
        seaweed_health = dict(skipped)
        checkpoint_lag: dict[str, Any] = {"status": "skipped", "reason": "cloud_lite_mode"}
    else:
        kafka_health, iceberg_health, seaweed_health = await asyncio.gather(
            asyncio.to_thread(_probe_kafka_sync, settings.kafka_bootstrap_servers),
            _probe_http(f"{settings.iceberg_rest_uri.rstrip('/')}/v1/config"),
            _probe_http(f"{settings.s3_endpoint.rstrip('/')}/"),
        )
        checkpoint_lag = {"status": kafka_health.get("status", "unknown"), "mode": "s3_checkpoint"}

    repo = AnalyticsRepository(settings)
    latest_score_age_sec = await repo.get_latest_score_age_sec(session)
    if latest_score_age_sec is not None:
        LATEST_SCORE_AGE_SECONDS.set(latest_score_age_sec)
        if latest_score_age_sec > 4500:
            await send_alert_webhook(
                settings,
                event_type="STALE_SCORES",
                message=f"Latest demand scores are {int(latest_score_age_sec)}s old (> 4500s).",
            )

    services = {
        "postgres": pg_health,
        "clickhouse": ch_health,
        "kafka": kafka_health,
        "iceberg_rest": iceberg_health,
        "seaweedfs": seaweed_health,
        "ad_sandbox": sandbox_health,
    }
    active_statuses = [
        svc["status"] for svc in services.values() if svc.get("status") != "skipped"
    ]
    if all(s == "healthy" for s in active_statuses):
        overall = "healthy"
    elif pg_health["status"] == "healthy":
        overall = "degraded"
    else:
        overall = "unhealthy"

    return {
        "overall_status": overall,
        "deployment_mode": settings.deployment_mode,
        "analytics_backend": settings.analytics_backend,
        "services": services,
        "kafka_checkpoint_lag": checkpoint_lag,
        "latest_score_age_sec": round(latest_score_age_sec, 1)
        if latest_score_age_sec is not None
        else None,
    }


@router.get("/metrics", include_in_schema=False)
async def prometheus_metrics() -> Response:
    """Expose Prometheus text metrics."""
    payload, content_type = render_prometheus_metrics()
    return Response(content=payload, media_type=content_type)
