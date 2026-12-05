"""GeoSurge FastAPI Serving & Programmatic Ad-Trigger Engine entrypoint."""

from __future__ import annotations

import asyncio
import logging
import os
from contextlib import asynccontextmanager, suppress
from typing import Any

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from engine.config import EngineSettings, get_settings
from engine.db.analytics_repo import AnalyticsRepository
from engine.db.models import Base
from engine.db.postgres import (
    dispose_postgres_engine,
    ensure_reference_seed,
    get_session_factory,
    init_postgres_engine,
)
from engine.rate_limit import HAS_SLOWAPI, limiter
from engine.routers import (
    analytics,
    approvals,
    assortment,
    ingest,
    internal,
    rules,
    spikes,
    system,
    webhooks,
)
from engine.services.dispatcher import (
    WebhookDispatcher,
    run_outbox_and_approval_sweeper_once,
)
from engine.services.hysteresis import evaluate_all_pins

logger = logging.getLogger("geosurge.engine.main")


async def _background_sweeper_loop(
    settings: EngineSettings,
    embedded_sandbox_app: Any | None,
) -> None:
    """Run outbox recovery + approval TTL expiry every 30s and periodic rule eval every 60s."""
    dispatcher = WebhookDispatcher(settings, embedded_sandbox_app=embedded_sandbox_app)
    analytics_repo = AnalyticsRepository(settings)
    tick = 0
    while True:
        try:
            await run_outbox_and_approval_sweeper_once(
                get_session_factory(), dispatcher
            )
            if tick % 2 == 1:
                await evaluate_all_pins(
                    get_session_factory(),
                    settings=settings,
                    analytics_repo=analytics_repo,
                    dispatcher=dispatcher,
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Background sweeper iteration failed: %s", exc)
        tick += 1
        await asyncio.sleep(settings.outbox_sweep_interval_seconds)


def create_app(
    *,
    settings: EngineSettings | None = None,
    enable_background_tasks: bool = True,
) -> FastAPI:
    """Construct the GeoSurge FastAPI application."""
    cfg = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        eng = init_postgres_engine(cfg)
        if cfg.async_database_url.startswith("sqlite"):
            async with eng.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
        async with get_session_factory()() as sess:
            await ensure_reference_seed(sess)

        sweeper_task: asyncio.Task[None] | None = None
        if enable_background_tasks:
            sweeper_task = asyncio.create_task(
                _background_sweeper_loop(
                    cfg, getattr(app.state, "embedded_sandbox_app", None)
                )
            )
        try:
            yield
        finally:
            if sweeper_task is not None:
                sweeper_task.cancel()
                with suppress(asyncio.CancelledError):
                    await sweeper_task
            ingest.flush_ingest_producer(5.0)
            await dispose_postgres_engine()

    app = FastAPI(
        title="GeoSurge Demand & Ad-Trigger Engine",
        version="0.1.0",
        description="Hyper-Local Demand Forecasting and Automated Ad-Trigger Engine API",
        lifespan=lifespan,
    )
    app.state.settings = cfg
    app.dependency_overrides[get_settings] = lambda: cfg

    if HAS_SLOWAPI:
        from slowapi.errors import RateLimitExceeded
        from slowapi.middleware import SlowAPIMiddleware
        from slowapi import _rate_limit_exceeded_handler

        app.state.limiter = limiter
        app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)
        app.add_middleware(SlowAPIMiddleware)

    app.add_middleware(
        CORSMiddleware,
        allow_origins=cfg.cors_origins_list,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    app.include_router(spikes.router)
    app.include_router(rules.router)
    app.include_router(approvals.router)
    app.include_router(assortment.router)
    app.include_router(ingest.router)
    app.include_router(webhooks.router)
    app.include_router(analytics.router)
    app.include_router(system.router)
    app.include_router(internal.router)

    app.state.embedded_sandbox_app = None
    if cfg.cloud_lite_embed_sandbox:
        from ad_sandbox.main import create_sandbox_app

        sandbox_app = create_sandbox_app(manage_lifespan=False, settings=cfg)
        app.state.embedded_sandbox_app = sandbox_app
        app.mount("/sandbox", sandbox_app)

    return app


app = create_app()


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "engine.main:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8000")),
    )
