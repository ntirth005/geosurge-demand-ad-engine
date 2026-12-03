"""Ad Sandbox FastAPI receiver (`:8001`) for Meta v27.0 & Google Ads v26 mutations."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any
from uuid import UUID

from fastapi import Depends, FastAPI, HTTPException, Request, status
from sqlalchemy import select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from engine.config import EngineSettings, get_settings
from engine.db.models import SandboxAdCampaign, SandboxProcessedWebhook
from engine.db.postgres import (
    dispose_postgres_engine,
    ensure_reference_seed,
    get_db_session,
    get_session_factory,
    init_postgres_engine,
)

META_ADSET_RE = re.compile(r"^adset_(\d{6})_([A-Za-z0-9_]+)$")
GOOGLE_BUDGET_RE = re.compile(r"budget_(\d{6})_([A-Za-z0-9_]+)$")


def _verify_signature(secret: str, raw_body: bytes, header_val: str | None) -> bool:
    if not secret or not header_val:
        return False
    expected = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    provided = header_val.strip()
    if provided.lower().startswith("sha256="):
        provided = provided.split("=", 1)[1].strip()
    return hmac.compare_digest(expected, provided.lower())


def _extract_idempotency_key(request: Request) -> UUID:
    raw_key = request.headers.get("Idempotency-Key")
    if not raw_key:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Missing Idempotency-Key header.",
        )
    try:
        return UUID(raw_key.strip())
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Invalid UUID in Idempotency-Key header.",
        ) from exc


async def _apply_dedup_first_mutation(
    session: AsyncSession,
    *,
    idempotency_key: UUID,
    platform: str,
    pin_code: str,
    external_adset_id: str,
    sku_theme: str,
    action: str,
    budget_paise: int,
    multiplier: float,
) -> dict[str, Any]:
    """Execute strict dedup-first campaign insert -> webhook ledger insert -> monotonic update."""
    campaign_key = f"{platform}:{pin_code}"
    now_utc = datetime.now(timezone.utc)
    dialect_name = session.bind.dialect.name if session.bind is not None else "postgresql"
    db_now = now_utc.replace(tzinfo=None) if dialect_name == "sqlite" else now_utc

    if dialect_name == "sqlite":
        from sqlalchemy.dialects.sqlite import insert as dialect_insert
    else:
        from sqlalchemy.dialects.postgresql import insert as dialect_insert

    # Step 1: Ensure parent campaign row exists without mutating live budget
    camp_stmt = (
        dialect_insert(SandboxAdCampaign)
        .values(
            campaign_key=campaign_key,
            platform=platform,
            pin_code=pin_code,
            external_adset_id=external_adset_id,
            sku_theme="GENERAL_SURGE",
            base_budget_paise=500000,
            current_budget_paise=500000,
            current_multiplier=Decimal("1.00"),
            last_signature_verified=False,
            updated_at_utc=db_now,
        )
        .on_conflict_do_nothing(index_elements=["campaign_key"])
    )
    await session.execute(camp_stmt)

    # Step 2: Dedup-first insert into sandbox_processed_webhooks
    proc_stmt = (
        dialect_insert(SandboxProcessedWebhook)
        .values(
            idempotency_key=idempotency_key,
            campaign_key=campaign_key,
            action=action,
            processed_at_utc=db_now,
        )
        .on_conflict_do_nothing(index_elements=["idempotency_key"])
        .returning(SandboxProcessedWebhook.idempotency_key)
    )
    inserted_key = (await session.execute(proc_stmt)).scalar_one_or_none()
    if inserted_key is None:
        await session.commit()
        return {
            "status": "ok",
            "deduplicated": True,
            "campaign_key": campaign_key,
            "action": action,
        }

    # Step 3: Monotonic timestamp-guarded budget update
    upd_stmt = (
        update(SandboxAdCampaign)
        .where(
            SandboxAdCampaign.campaign_key == campaign_key,
            SandboxAdCampaign.updated_at_utc <= db_now,
        )
        .values(
            external_adset_id=external_adset_id,
            sku_theme=sku_theme,
            current_budget_paise=int(budget_paise),
            current_multiplier=Decimal(f"{multiplier:.2f}"),
            last_idempotency_key=idempotency_key,
            last_signature_verified=True,
            updated_at_utc=db_now,
        )
    )
    await session.execute(upd_stmt)
    await session.commit()

    return {
        "status": "ok",
        "deduplicated": False,
        "campaign_key": campaign_key,
        "external_adset_id": external_adset_id,
        "sku_theme": sku_theme,
        "current_budget_paise": int(budget_paise),
        "current_multiplier": round(float(multiplier), 2),
        "action": action,
    }


def create_sandbox_app(
    *, manage_lifespan: bool = True, settings: EngineSettings | None = None
) -> FastAPI:
    """Create the Ad Sandbox FastAPI application (standalone or embedded)."""

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        cfg = settings or get_settings()
        init_postgres_engine(cfg)
        async with get_session_factory()() as sess:
            await ensure_reference_seed(sess)
        yield
        await dispose_postgres_engine()

    sandbox = FastAPI(
        title="GeoSurge Ad Sandbox",
        version="0.1.0",
        lifespan=lifespan if manage_lifespan else None,
    )
    if settings is not None:
        sandbox.dependency_overrides[get_settings] = lambda: settings

    @sandbox.get("/sandbox/health")
    async def sandbox_health(session: AsyncSession = Depends(get_db_session)) -> dict[str, str]:
        await session.execute(text("SELECT 1"))
        return {"status": "healthy", "service": "ad-sandbox"}

    @sandbox.get("/sandbox/campaigns")
    async def list_sandbox_campaigns(
        session: AsyncSession = Depends(get_db_session),
    ) -> dict[str, Any]:
        rows = (
            await session.execute(
                select(SandboxAdCampaign).order_by(
                    SandboxAdCampaign.pin_code.asc(), SandboxAdCampaign.platform.asc()
                )
            )
        ).scalars().all()
        return {
            "campaigns": [
                {
                    "campaign_key": c.campaign_key,
                    "platform": c.platform,
                    "pin_code": c.pin_code,
                    "external_adset_id": c.external_adset_id,
                    "sku_theme": c.sku_theme,
                    "base_budget_paise": int(c.base_budget_paise),
                    "current_budget_paise": int(c.current_budget_paise),
                    "current_multiplier": float(c.current_multiplier),
                    "last_idempotency_key": (
                        str(c.last_idempotency_key) if c.last_idempotency_key else None
                    ),
                    "last_signature_verified": bool(c.last_signature_verified),
                    "updated_at_utc": c.updated_at_utc.isoformat(),
                }
                for c in rows
            ]
        }

    @sandbox.post("/v27.0/act_900100/adsets/{adset_id}")
    async def receive_meta_mutation(
        adset_id: str,
        request: Request,
        session: AsyncSession = Depends(get_db_session),
        settings: EngineSettings = Depends(get_settings),
    ) -> dict[str, Any]:
        raw_body = await request.body()
        if not _verify_signature(
            settings.webhook_secret, raw_body, request.headers.get("X-GeoSurge-Signature")
        ):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid X-GeoSurge-Signature HMAC.",
            )
        idempotency_key = _extract_idempotency_key(request)
        payload = json.loads(raw_body.decode("utf-8"))
        meta = payload.get("geosurge_metadata") or {}

        match = META_ADSET_RE.match(adset_id)
        pin_code = str(meta.get("pin_code") or (match.group(1) if match else ""))
        sku_theme = str(meta.get("sku_theme") or (match.group(2) if match else "GENERAL_SURGE"))
        if not pin_code or (match and match.group(1) != pin_code):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="Mismatched pin_code between adset path and geosurge_metadata.",
            )

        action = str(meta.get("action", "BOOST_START"))
        multiplier = float(meta.get("multiplier", 1.0))
        daily_budget = int(payload.get("daily_budget", 500000))

        return await _apply_dedup_first_mutation(
            session,
            idempotency_key=idempotency_key,
            platform="META",
            pin_code=pin_code,
            external_adset_id=adset_id,
            sku_theme=sku_theme,
            action=action,
            budget_paise=daily_budget,
            multiplier=multiplier,
        )

    @sandbox.post("/v26/customers/900200/campaignBudgets:mutate")
    async def receive_google_mutation(
        request: Request,
        session: AsyncSession = Depends(get_db_session),
        settings: EngineSettings = Depends(get_settings),
    ) -> dict[str, Any]:
        raw_body = await request.body()
        if not _verify_signature(
            settings.webhook_secret, raw_body, request.headers.get("X-GeoSurge-Signature")
        ):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid X-GeoSurge-Signature HMAC.",
            )
        idempotency_key = _extract_idempotency_key(request)
        payload = json.loads(raw_body.decode("utf-8"))
        meta = payload.get("geosurge_metadata") or {}
        ops = payload.get("operations") or []
        if not ops:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="Google Ads mutate payload requires operations[].",
            )
        upd = ops[0].get("update") or {}
        resource_name = str(upd.get("resourceName", ""))
        match = GOOGLE_BUDGET_RE.search(resource_name)

        pin_code = str(meta.get("pin_code") or (match.group(1) if match else ""))
        sku_theme = str(meta.get("sku_theme") or (match.group(2) if match else "GENERAL_SURGE"))
        if not pin_code or (match and match.group(1) != pin_code):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="Mismatched pin_code between resourceName and geosurge_metadata.",
            )

        amount_micros = int(upd.get("amountMicros", 5_000_000_000))
        budget_paise = int(round(amount_micros / 10_000))
        action = str(meta.get("action", "BOOST_START"))
        multiplier = float(meta.get("multiplier", 1.0))

        return await _apply_dedup_first_mutation(
            session,
            idempotency_key=idempotency_key,
            platform="GOOGLE",
            pin_code=pin_code,
            external_adset_id=f"budget_{pin_code}_{sku_theme}",
            sku_theme=sku_theme,
            action=action,
            budget_paise=budget_paise,
            multiplier=multiplier,
        )

    return sandbox


app = create_sandbox_app(manage_lifespan=True)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "ad_sandbox.main:app",
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8001")),
    )
