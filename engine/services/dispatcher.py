"""HMAC-SHA256 webhook dispatcher, 5x exponential retry, and 30s Outbox/Approval sweeper."""

from __future__ import annotations

import asyncio
import json
import logging
import random
import time
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from engine.config import EngineSettings
from engine.db.models import (
    AdRule,
    PendingBoostApproval,
    PinCodeState,
    WebhookAuditLog,
)
from engine.metrics import WEBHOOK_DISPATCH_DURATION_SECONDS, WEBHOOK_FAILURES_TOTAL
from engine.security import build_approval_action_token, sign_payload_sha256
from engine.services.adapters import AdPlatformAdapter

logger = logging.getLogger("geosurge.engine.dispatcher")

MAX_WEBHOOK_ATTEMPTS = 5
RETRY_BACKOFF_SCHEDULE_SEC = (0.5, 1.0, 2.0, 4.0, 8.0)


def canonical_json_bytes(payload: dict[str, Any]) -> bytes:
    """Serialize payload deterministically so HMAC signatures verify over exact bytes."""
    return json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")


async def send_alert_webhook(
    settings: EngineSettings,
    *,
    event_type: str,
    message: str,
    details: dict[str, Any] | None = None,
) -> None:
    """Best-effort operational alert webhook (`ALERT_WEBHOOK_URL`)."""
    if not settings.alert_webhook_url:
        return
    body = {
        "ts_utc": datetime.now(timezone.utc).isoformat(),
        "service": "geosurge-engine",
        "event": event_type,
        "text": message,
        "details": details or {},
    }
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            await client.post(settings.alert_webhook_url, json=body)
    except Exception as exc:  # pragma: no cover - best-effort alert
        logger.warning("Alert webhook delivery failed (%s): %s", event_type, exc)


async def send_approval_notification(
    settings: EngineSettings,
    approval: PendingBoostApproval,
) -> None:
    """Best-effort Slack/WhatsApp 1-click approval card notification (`APPROVAL_WEBHOOK_URL`)."""
    if not settings.approval_webhook_url:
        return
    exp_unix = int(approval.expires_at_utc.timestamp())
    action_token = build_approval_action_token(
        settings.webhook_secret, str(approval.approval_id), exp_unix
    )
    body = {
        "event": "APPROVAL_REQUIRED",
        "approval_id": str(approval.approval_id),
        "pin_code": approval.pin_code,
        "city_id": approval.city_id,
        "platform": approval.platform,
        "sku_theme": approval.sku_theme,
        "proposed_multiplier": float(approval.proposed_multiplier),
        "spike_score": float(approval.spike_score),
        "primary_driver": approval.primary_driver,
        "projected_hourly_spend_inr": float(approval.projected_hourly_spend_inr),
        "expires_at_utc": approval.expires_at_utc.isoformat(),
        "action_token": action_token,
        "text": (
            f"GeoSurge Approval Needed: {approval.city_id} pin {approval.pin_code} "
            f"(score {float(approval.spike_score):.1f}, {approval.proposed_multiplier}x, "
            f"{approval.sku_theme})"
        ),
    }
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            await client.post(settings.approval_webhook_url, json=body)
    except Exception as exc:  # pragma: no cover - best-effort notification
        logger.warning("Approval webhook notification failed: %s", exc)


class WebhookDispatcher:
    """Signs and delivers outbound ad webhooks outside DB locks with outbox recovery."""

    def __init__(
        self,
        settings: EngineSettings,
        *,
        http_client: httpx.AsyncClient | None = None,
        retry_delays: tuple[float, ...] = RETRY_BACKOFF_SCHEDULE_SEC,
        embedded_sandbox_app: Any | None = None,
    ) -> None:
        self.settings = settings
        self.adapter = AdPlatformAdapter(settings)
        self._http_client = http_client
        self.retry_delays = retry_delays
        self.embedded_sandbox_app = embedded_sandbox_app

    def _build_client(self) -> tuple[httpx.AsyncClient, bool]:
        if self._http_client is not None:
            return self._http_client, False
        if self.settings.cloud_lite_embed_sandbox and self.embedded_sandbox_app is not None:
            transport = httpx.ASGITransport(app=self.embedded_sandbox_app)
            return httpx.AsyncClient(transport=transport, base_url="http://sandbox.local", timeout=5.0), True
        return httpx.AsyncClient(timeout=5.0), True

    def resolve_target_url_and_headers(self, audit_row: WebhookAuditLog) -> tuple[str, dict[str, str]]:
        """Compute target URL and platform headers from a persisted `WebhookAuditLog`."""
        meta = (audit_row.request_payload or {}).get("geosurge_metadata", {})
        daily_base = 5000.0
        prepared = self.adapter.build_request(
            platform=audit_row.platform,
            pin_code=audit_row.pin_code,
            action=audit_row.action,
            sku_theme=audit_row.sku_theme,
            multiplier=float(audit_row.applied_multiplier),
            daily_base_budget_inr=daily_base,
            spike_score=float(audit_row.spike_score),
            primary_driver=str(meta.get("primary_driver", "")),
            idempotency_key=audit_row.idempotency_key,
        )
        return prepared.url, prepared.headers

    async def dispatch_audit_log(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        log_id: UUID,
    ) -> dict[str, Any]:
        """Deliver one persisted `PENDING` audit row with HMAC signing and bounded retries."""
        async with session_factory() as session:
            row = await session.get(WebhookAuditLog, log_id)
            if row is None:
                return {"log_id": str(log_id), "status": "not_found"}
            if row.delivery_status == "DELIVERED":
                return {"log_id": str(log_id), "status": "already_delivered"}
            raw_bytes = canonical_json_bytes(row.request_payload)
            signature = sign_payload_sha256(self.settings.webhook_secret, raw_bytes)
            target_url, extra_headers = self.resolve_target_url_and_headers(row)
            idempotency_key = str(row.idempotency_key)
            platform = row.platform
            action = row.action

        headers = {
            "Content-Type": "application/json",
            "X-GeoSurge-Signature": signature,
            "Idempotency-Key": idempotency_key,
            **extra_headers,
        }

        client, should_close = self._build_client()
        started = time.perf_counter()
        last_status: int | None = None
        last_body: dict[str, Any] | None = None
        attempts = 0
        delivered = False

        try:
            for attempt in range(1, MAX_WEBHOOK_ATTEMPTS + 1):
                attempts = attempt
                try:
                    resp = await client.post(target_url, content=raw_bytes, headers=headers)
                    last_status = resp.status_code
                    try:
                        parsed = resp.json()
                        last_body = parsed if isinstance(parsed, dict) else {"body": parsed}
                    except Exception:
                        last_body = {"text": resp.text[:500]}

                    if 200 <= resp.status_code < 300:
                        delivered = True
                        break
                    if 400 <= resp.status_code < 500:
                        # Non-retryable client/signature error
                        break
                except httpx.HTTPError as exc:
                    last_status = None
                    last_body = {"error": str(exc)}

                if attempt < MAX_WEBHOOK_ATTEMPTS:
                    base_delay = self.retry_delays[min(attempt - 1, len(self.retry_delays) - 1)]
                    jitter = random.uniform(0.0, min(0.15, base_delay * 0.25)) if base_delay > 0 else 0.0
                    await asyncio.sleep(base_delay + jitter)
        finally:
            if should_close:
                await client.aclose()

        latency_ms = int(round((time.perf_counter() - started) * 1000.0))
        final_status = "DELIVERED" if delivered else "FAILED"
        WEBHOOK_DISPATCH_DURATION_SECONDS.labels(platform=platform, action=action).observe(
            latency_ms / 1000.0
        )
        if not delivered:
            WEBHOOK_FAILURES_TOTAL.labels(platform=platform, action=action).inc()

        async with session_factory() as session:
            row = await session.get(WebhookAuditLog, log_id)
            if row is not None:
                row.hmac_signature = signature
                row.http_status = last_status
                row.response_body = last_body
                row.attempt_count = (row.attempt_count or 0) + attempts
                row.latency_ms = latency_ms
                row.delivery_status = final_status
                row.lease_until_utc = None
                await session.commit()

        if not delivered:
            await send_alert_webhook(
                self.settings,
                event_type="WEBHOOK_DELIVERY_FAILED",
                message=f"GeoSurge webhook {log_id} ({platform} {action}) failed after {attempts} attempts.",
                details={"log_id": str(log_id), "http_status": last_status, "response": last_body},
            )

        return {
            "log_id": str(log_id),
            "delivery_status": final_status,
            "http_status": last_status,
            "attempts": attempts,
            "latency_ms": latency_ms,
        }

    async def dispatch_many(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        log_ids: list[UUID],
    ) -> list[dict[str, Any]]:
        """Dispatch multiple persisted webhook audit logs concurrently."""
        if not log_ids:
            return []
        return list(
            await asyncio.gather(
                *(self.dispatch_audit_log(session_factory, lid) for lid in log_ids)
            )
        )


async def run_outbox_and_approval_sweeper_once(
    session_factory: async_sessionmaker[AsyncSession],
    dispatcher: WebhookDispatcher,
    *,
    now_utc: datetime | None = None,
    stale_pending_cutoff_sec: int = 60,
    lease_duration_sec: int = 60,
) -> dict[str, int]:
    """Expire overdue approvals and re-dispatch stale `PENDING` webhook outbox entries."""
    now = now_utc or datetime.now(timezone.utc)
    expired_count = 0
    claimed_log_ids: list[UUID] = []

    async with session_factory() as session:
        # (a) Expire overdue pending_boost_approvals and suppress immediate re-queue spam
        overdue_stmt = (
            select(PendingBoostApproval)
            .where(
                PendingBoostApproval.status == "PENDING",
                PendingBoostApproval.expires_at_utc <= now,
            )
            .with_for_update(skip_locked=True)
        )
        overdue_rows = (await session.execute(overdue_stmt)).scalars().all()
        for approval in overdue_rows:
            approval.status = "EXPIRED"
            approval.decided_by = "system_ttl_sweeper"
            approval.decided_at_utc = now
            expired_count += 1

            pin_state = await session.get(PinCodeState, approval.pin_code)
            rule = await session.get(AdRule, approval.rule_id) if approval.rule_id else None
            cooldown_mins = int(rule.cooldown_minutes) if rule else 120
            if pin_state is not None:
                pin_state.approval_suppressed_rule_id = approval.rule_id
                pin_state.approval_suppressed_until_utc = now + timedelta(minutes=cooldown_mins)
                pin_state.updated_at_utc = now

        # (b) Claim orphaned PENDING webhooks whose lease expired (> 60s cutoff)
        cutoff = now - timedelta(seconds=stale_pending_cutoff_sec)
        pending_stmt = (
            select(WebhookAuditLog)
            .where(
                WebhookAuditLog.delivery_status == "PENDING",
                WebhookAuditLog.created_at_utc < cutoff,
                (WebhookAuditLog.lease_until_utc.is_(None))
                | (WebhookAuditLog.lease_until_utc < now),
            )
            .with_for_update(skip_locked=True)
        )
        pending_rows = (await session.execute(pending_stmt)).scalars().all()
        new_lease = now + timedelta(seconds=lease_duration_sec)
        for row in pending_rows:
            row.lease_until_utc = new_lease
            claimed_log_ids.append(row.log_id)

        await session.commit()

    if claimed_log_ids:
        await dispatcher.dispatch_many(session_factory, claimed_log_ids)

    return {
        "expired_approvals": expired_count,
        "swept_webhooks": len(claimed_log_ids),
    }
