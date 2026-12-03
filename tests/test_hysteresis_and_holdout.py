"""Comprehensive Step 3.4 & Step 3.5 Verification Suite (Hysteresis, Holdout, Supply, Autonomy & Sandbox)."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select

from ad_sandbox.main import create_sandbox_app
from engine.config import EngineSettings
from engine.db.analytics_repo import AnalyticsRepository
from engine.db.models import (
    AdRule,
    DailySpendLedger,
    GeoHoldoutAssignment,
    OlapGoldDemandScore,
    OlapHourlyActual,
    OlapHourlyAdSpend,
    PendingBoostApproval,
    PinCodeState,
    SandboxAdCampaign,
    WebhookAuditLog,
)
from engine.db.postgres import (
    dispose_postgres_engine,
    ensure_reference_seed,
    get_session_factory,
    init_postgres_engine,
)
from engine.main import create_app
from engine.security import sign_payload_sha256
from engine.services.dispatcher import (
    WebhookDispatcher,
    canonical_json_bytes,
    run_outbox_and_approval_sweeper_once,
)
from engine.services.hysteresis import evaluate_all_pins, process_approval_decision
from shared import load_pincodes_raw


def _make_test_settings(db_path: Path, **overrides: Any) -> EngineSettings:
    defaults: dict[str, Any] = {
        "app_env": "test",
        "deployment_mode": "cloud_lite",
        "analytics_backend": "postgres",
        "webhook_target_mode": "sandbox",
        "cloud_lite_embed_sandbox": True,
        "database_url": f"sqlite+aiosqlite:///{db_path.as_posix()}",
        "api_write_key": "test-api-write-key-1234567890",
        "internal_service_token": "test-internal-token-1234567890",
        "webhook_secret": "test-webhook-secret-1234567890",
        "shopify_webhook_secret": "shopify-secret-xyz",
        "petpooja_webhook_secret": "petpooja-secret-xyz",
        "urbanpiper_webhook_secret": "urbanpiper-secret-xyz",
        "supply_telemetry_ttl_minutes": 45,
    }
    defaults.update(overrides)
    return EngineSettings(**defaults)


async def _seed_scores(
    pin_overrides: dict[str, dict[str, Any]],
    *,
    now_utc: datetime | None = None,
) -> None:
    now = now_utc or datetime.now(timezone.utc)
    hour_floor = now.replace(minute=0, second=0, microsecond=0)
    factory = get_session_factory()
    async with factory() as session:
        for p in load_pincodes_raw():
            code = str(p["pin_code"])
            ovr = pin_overrides.get(code, {})
            existing = await session.get(
                OlapGoldDemandScore, (str(p["city_id"]), code, hour_floor)
            )
            if existing is None:
                session.add(
                    OlapGoldDemandScore(
                        city_id=str(p["city_id"]),
                        pin_code=code,
                        zone_name=str(p["zone_name"]),
                        lat=float(p["lat"]),
                        lon=float(p["lon"]),
                        cohort=str(p["cohort"]),
                        forecast_hour_utc=hour_floor,
                        temp_c=float(ovr.get("temp_c", 28.0)),
                        precip_mm=float(ovr.get("precip_mm", 0.0)),
                        us_aqi=int(ovr.get("us_aqi", 60)),
                        event_intensity=float(ovr.get("event_intensity", 0.0)),
                        predicted_orders=float(ovr.get("predicted_orders", 220.0)),
                        counterfactual_baseline_orders=float(p["baseline_hourly_orders"]),
                        exogenous_lift_pct=float(ovr.get("exogenous_lift_pct", 30.0)),
                        spike_score=float(ovr.get("spike_score", 25.0)),
                        recommended_multiplier=float(ovr.get("recommended_multiplier", 1.85)),
                        primary_driver=str(ovr.get("primary_driver", "Normal Baseline")),
                        primary_driver_category=str(ovr.get("primary_driver_category", "NONE")),
                        top_drivers_json=json.dumps(
                            [{"feature": "precip_mm", "shap_impact": 18.2, "value": 24.5}]
                        ),
                        scoring_mode="LGBM",
                        model_version="test_v1",
                        scored_at_utc=now,
                    )
                )
            else:
                existing.spike_score = float(ovr.get("spike_score", existing.spike_score))
                existing.recommended_multiplier = float(
                    ovr.get("recommended_multiplier", existing.recommended_multiplier)
                )
                existing.primary_driver = str(ovr.get("primary_driver", existing.primary_driver))
                existing.primary_driver_category = str(
                    ovr.get("primary_driver_category", existing.primary_driver_category)
                )
                existing.scored_at_utc = now
        await session.commit()


def test_production_secret_validation_rejects_defaults() -> None:
    """Verify APP_ENV=production fails fast when dev secrets or short keys are used."""
    with pytest.raises(ValueError, match="Production security violation"):
        EngineSettings(
            app_env="production",
            deployment_mode="cloud_lite",
            analytics_backend="postgres",
            webhook_secret="dev-hmac-secret-change-me",
            internal_service_token="strong-internal-token-1234567890",
            api_write_key="strong-api-write-key-1234567890",
            postgres_password="strong-postgres-password-1234567890",
        )

    valid = EngineSettings(
        app_env="production",
        deployment_mode="cloud_lite",
        analytics_backend="postgres",
        webhook_secret="prod-hmac-secret-9876543210abcdef",
        internal_service_token="prod-internal-token-9876543210abcdef",
        api_write_key="prod-api-write-key-9876543210abcdef",
        postgres_password="prod-postgres-password-9876543210abcdef",
    )
    assert valid.app_env == "production"


def test_api_contracts_ingest_rules_heatmap_and_analytics(tmp_path: Path) -> None:
    """Step 3.4 gate: OpenAPI 3.1, 30-pin heatmap, Prometheus /metrics, HMAC ingest, rule CRUD, Welch's t-test."""
    db_file = tmp_path / "step34.db"
    settings = _make_test_settings(db_file)
    app = create_app(settings=settings, enable_background_tasks=False)

    with TestClient(app) as client:
        # 1. OpenAPI 3.1 + /metrics
        openapi_resp = client.get("/openapi.json")
        assert openapi_resp.status_code == 200
        assert openapi_resp.json()["openapi"].startswith("3.1")

        metrics_resp = client.get("/metrics")
        assert metrics_resp.status_code == 200

        # 2. Heatmap always returns all 30 pins
        heatmap_resp = client.get("/api/v1/geo/heatmap")
        assert heatmap_resp.status_code == 200
        assert len(heatmap_resp.json()["pins"]) == 30

        # 3. Rule CRUD auth + hysteresis gap + active-rule 409 guard
        unauth = client.post(
            "/api/v1/rules",
            json={
                "name": "Unauth Rule",
                "city_id": "BOM",
                "platform": "META",
                "trigger_threshold": 80,
                "reset_threshold": 65,
            },
        )
        assert unauth.status_code == 401

        bad_gap = client.post(
            "/api/v1/rules",
            headers={"X-API-Key": settings.api_write_key},
            json={
                "name": "Narrow Gap",
                "city_id": "BOM",
                "platform": "META",
                "trigger_threshold": 75,
                "reset_threshold": 70,
            },
        )
        assert bad_gap.status_code == 422

        created = client.post(
            "/api/v1/rules",
            headers={"X-API-Key": settings.api_write_key},
            json={
                "name": "Custom Monsoon Rule",
                "city_id": "BOM",
                "pin_code": "400053",
                "platform": "BOTH",
                "driver_filter": "RAIN",
                "target_sku_theme": "HOT_BEVERAGES_RAINWEAR",
                "trigger_threshold": 76,
                "reset_threshold": 62,
                "cooldown_minutes": 120,
                "max_multiplier": 2.0,
                "priority": 50,
            },
        )
        assert created.status_code == 201
        rule_id = created.json()["rule_id"]

        # 4. Shopify HMAC POS order ingestion + Store Capacity ingestion
        shopify_payload = json.dumps(
            {
                "id": 99001,
                "created_at": datetime.now(timezone.utc).isoformat(),
                "total_price": "540.00",
                "shipping_address": {"zip": "400053"},
                "line_items": [{"title": "Masala Chai", "quantity": 2}],
            }
        ).encode("utf-8")
        bad_shopify = client.post(
            "/api/v1/ingest/orders?source=shopify",
            content=shopify_payload,
            headers={"X-Shopify-Hmac-Sha256": "tampered", "Content-Type": "application/json"},
        )
        assert bad_shopify.status_code == 401

        shopify_hmac = base64.b64encode(
            hmac.new(settings.shopify_webhook_secret.encode("utf-8"), shopify_payload, hashlib.sha256).digest()
        ).decode("utf-8")
        ok_shopify = client.post(
            "/api/v1/ingest/orders?source=shopify",
            content=shopify_payload,
            headers={"X-Shopify-Hmac-Sha256": shopify_hmac, "Content-Type": "application/json"},
        )
        assert ok_shopify.status_code == 202
        assert ok_shopify.json()["ingested_count"] == 1

        cap_resp = client.post(
            "/api/v1/ingest/store-capacity",
            headers={"X-API-Key": settings.api_write_key},
            json={"pin_code": "400053", "utilization_pct": 52.0, "rider_eta_min": 18, "is_unserviceable": False},
        )
        assert cap_resp.status_code == 200
        assert "capacity_updated_at_utc" in cap_resp.json()

        # 5. Incrementality handles empty / low-variance without NaN
        inc_empty = client.get("/api/v1/analytics/incrementality")
        assert inc_empty.status_code == 200
        assert inc_empty.json()["t_stat"] is None
        assert inc_empty.json()["p_value"] is None

        # Cleanup rule
        del_resp = client.delete(
            f"/api/v1/rules/{rule_id}",
            headers={"X-API-Key": settings.api_write_key},
        )
        assert del_resp.status_code == 204


@pytest.mark.asyncio
async def test_hysteresis_holdout_supply_autonomy_and_sandbox(tmp_path: Path) -> None:
    """Step 3.5 gate: hysteresis deadband, 0% Control leakage, Supply Breaker, SKU routing, Autonomy, Sweeper & Sandbox."""
    db_file = tmp_path / "step35.db"
    settings = _make_test_settings(db_file)
    app = create_app(settings=settings, enable_background_tasks=False)
    sandbox_app = app.state.embedded_sandbox_app
    dispatcher = WebhookDispatcher(
        settings,
        retry_delays=(0.0,),
        embedded_sandbox_app=sandbox_app,
    )
    repo = AnalyticsRepository(settings)

    with TestClient(app):
        factory = get_session_factory()
        base_now = datetime.now(timezone.utc).replace(minute=10, second=0, microsecond=0)

        # ------------------------------------------------------------------
        # 1. Verify 0.00% Control-Group Leakage across ALL 15 Control pins
        #    + Driver-to-SKU routing on 400053 (RAIN -> HOT_BEVERAGES_RAINWEAR)
        # ------------------------------------------------------------------
        all_pins = load_pincodes_raw()
        control_pins = [p["pin_code"] for p in all_pins if p["cohort"] == "CONTROL"]
        assert len(control_pins) == 15

        overrides: dict[str, dict[str, Any]] = {
            c_pin: {
                "spike_score": 92.0,
                "recommended_multiplier": 2.0,
                "primary_driver": "Heavy Rainfall (24.5 mm/hr)",
                "primary_driver_category": "RAIN",
            }
            for c_pin in control_pins
        }
        overrides["400053"] = {
            "spike_score": 85.0,
            "recommended_multiplier": 1.85,
            "primary_driver": "Heavy Rainfall (24.5 mm/hr)",
            "primary_driver_category": "RAIN",
        }
        await _seed_scores(overrides, now_utc=base_now)

        started_ts = time.perf_counter()
        res1 = await evaluate_all_pins(
            factory,
            settings=settings,
            analytics_repo=repo,
            dispatcher=dispatcher,
            now_utc=base_now,
        )
        eval_latency_ms = (time.perf_counter() - started_ts) * 1000.0
        assert eval_latency_ms < 5000.0
        assert res1["suppressed_control"] == 15
        assert res1["boosts_started"] == 1

        async with factory() as sess:
            # Verify zero Control pins transitioned or received webhooks/approvals
            ctrl_states = (
                await sess.execute(
                    select(PinCodeState).where(PinCodeState.pin_code.in_(control_pins))
                )
            ).scalars().all()
            assert all(s.current_state == "IDLE" for s in ctrl_states)

            ctrl_outbound = (
                await sess.execute(
                    select(WebhookAuditLog).where(
                        WebhookAuditLog.cohort == "CONTROL",
                        WebhookAuditLog.action.in_(["BOOST_START", "BOOST_RESET"]),
                    )
                )
            ).scalars().all()
            assert len(ctrl_outbound) == 0

            # Verify 400053 is BOOST_ACTIVE with HOT_BEVERAGES_RAINWEAR and Sandbox updated
            st_400053 = await sess.get(PinCodeState, "400053")
            assert st_400053 is not None
            assert st_400053.current_state == "BOOST_ACTIVE"
            assert float(st_400053.active_multiplier) == 1.85
            assert st_400053.active_sku_theme == "HOT_BEVERAGES_RAINWEAR"

            meta_camp = await sess.get(SandboxAdCampaign, "META:400053")
            google_camp = await sess.get(SandboxAdCampaign, "GOOGLE:400053")
            assert meta_camp is not None and google_camp is not None
            assert meta_camp.sku_theme == "HOT_BEVERAGES_RAINWEAR"
            assert meta_camp.current_budget_paise == 925000
            assert float(google_camp.current_multiplier) == 1.85
            assert meta_camp.last_signature_verified is True

        # ------------------------------------------------------------------
        # 2. Deadband anti-flapping check (spike=68 is between 60 and 75 -> stays BOOST_ACTIVE)
        #    Then drop spike=52 (< 60) -> BOOST_RESET preserves HOT_BEVERAGES_RAINWEAR -> COOLDOWN
        # ------------------------------------------------------------------
        await _seed_scores(
            {
                "400053": {
                    "spike_score": 68.0,
                    "recommended_multiplier": 1.40,
                    "primary_driver_category": "RAIN",
                }
            },
            now_utc=base_now,
        )
        res_deadband = await evaluate_all_pins(
            factory,
            settings=settings,
            analytics_repo=repo,
            dispatcher=dispatcher,
            now_utc=base_now + timedelta(minutes=10),
        )
        assert res_deadband["boosts_reset"] == 0
        async with factory() as sess:
            st = await sess.get(PinCodeState, "400053")
            assert st is not None and st.current_state == "BOOST_ACTIVE"
            assert float(st.active_multiplier) == 1.85  # Locked until cooldown

        await _seed_scores(
            {
                "400053": {
                    "spike_score": 52.0,
                    "recommended_multiplier": 1.0,
                    "primary_driver_category": "RAIN",
                }
            },
            now_utc=base_now,
        )
        res_reset = await evaluate_all_pins(
            factory,
            settings=settings,
            analytics_repo=repo,
            dispatcher=dispatcher,
            now_utc=base_now + timedelta(minutes=20),
        )
        assert res_reset["boosts_reset"] == 1
        async with factory() as sess:
            st = await sess.get(PinCodeState, "400053")
            assert st is not None and st.current_state == "COOLDOWN"
            assert st.active_sku_theme is None
            reset_logs = (
                await sess.execute(
                    select(WebhookAuditLog).where(
                        WebhookAuditLog.pin_code == "400053",
                        WebhookAuditLog.action == "BOOST_RESET",
                    )
                )
            ).scalars().all()
            assert len(reset_logs) == 2
            assert all(log.sku_theme == "HOT_BEVERAGES_RAINWEAR" for log in reset_logs)
            assert all(log.delivery_status == "DELIVERED" for log in reset_logs)

            # Advance past 120-min cooldown -> transitions back to IDLE
            await evaluate_all_pins(
                factory,
                settings=settings,
                analytics_repo=repo,
                dispatcher=dispatcher,
                now_utc=base_now + timedelta(minutes=145),
            )
            async with factory() as sess_idle:
                st_idle = await sess_idle.get(PinCodeState, "400053")
                assert st_idle is not None and st_idle.current_state == "IDLE"

        # ------------------------------------------------------------------
        # 3. Supply Circuit Breaker + TREATMENT-only spillover + 45m OMS TTL expiry
        # ------------------------------------------------------------------
        async with factory() as sess:
            st = await sess.get(PinCodeState, "400053")
            assert st is not None
            st.live_capacity_utilization_pct = Decimal("92.00")
            st.live_rider_eta_min = 42
            st.capacity_updated_at_utc = base_now + timedelta(minutes=150)
            await sess.commit()

        await _seed_scores(
            {
                "400053": {
                    "spike_score": 88.0,
                    "recommended_multiplier": 1.9,
                    "primary_driver_category": "RAIN",
                }
            },
            now_utc=base_now,
        )
        res_supply = await evaluate_all_pins(
            factory,
            settings=settings,
            analytics_repo=repo,
            dispatcher=dispatcher,
            now_utc=base_now + timedelta(minutes=155),
        )
        assert res_supply["suppressed_supply"] == 1
        async with factory() as sess:
            sup_log = (
                await sess.execute(
                    select(WebhookAuditLog)
                    .where(
                        WebhookAuditLog.pin_code == "400053",
                        WebhookAuditLog.action == "SUPPRESSED_SUPPLY_CONSTRAINED",
                    )
                    .order_by(WebhookAuditLog.created_at_utc.desc())
                )
            ).scalars().first()
            assert sup_log is not None
            spillovers = (sup_log.response_body or {}).get("recommended_spillover_pins", [])
            assert set(spillovers).issubset({"400050", "400076"})
            assert len(spillovers) >= 1

        # Advance 50 min (> 45 min TTL) -> stale OMS values expire cleanly and boost activates
        res_ttl = await evaluate_all_pins(
            factory,
            settings=settings,
            analytics_repo=repo,
            dispatcher=dispatcher,
            now_utc=base_now + timedelta(minutes=205),
        )
        assert res_ttl["boosts_started"] == 1

        # ------------------------------------------------------------------
        # 4. Daily IST Spend Cap Guardrail
        # ------------------------------------------------------------------
        async with factory() as sess:
            from zoneinfo import ZoneInfo

            ist_date = (base_now + timedelta(minutes=210)).astimezone(ZoneInfo("Asia/Kolkata")).date()
            # Pre-fill daily spend near 2500 INR cap on 560034
            sess.add(
                DailySpendLedger(
                    spend_date_ist=ist_date,
                    pin_code="560034",
                    committed_spend_inr=Decimal("2450.00"),
                    boost_activations=2,
                )
            )
            await sess.commit()

        await _seed_scores(
            {
                "560034": {
                    "spike_score": 86.0,
                    "recommended_multiplier": 1.9,
                    "primary_driver_category": "RAIN",
                }
            },
            now_utc=base_now,
        )
        res_cap = await evaluate_all_pins(
            factory,
            settings=settings,
            analytics_repo=repo,
            dispatcher=dispatcher,
            now_utc=base_now + timedelta(minutes=210),
        )
        assert res_cap["suppressed_budget"] >= 1

        # ------------------------------------------------------------------
        # 5. Graduated Autonomy: SHADOW & APPROVAL_REQUIRED + Outbox Sweeper
        # ------------------------------------------------------------------
        async with factory() as sess:
            shadow_rule = AdRule(
                name="Shadow Heat Pilot",
                city_id="BLR",
                pin_code="560038",
                platform="META",
                driver_filter="HEAT",
                target_sku_theme="COLD_DRINKS_SUMMER",
                execution_mode="SHADOW",
                trigger_threshold=Decimal("70.00"),
                reset_threshold=Decimal("55.00"),
                cooldown_minutes=120,
                max_multiplier=Decimal("1.80"),
                priority=90,
                is_enabled=True,
            )
            approval_rule = AdRule(
                name="Approval Required Event",
                city_id="BLR",
                pin_code="560066",
                platform="META",
                driver_filter="EVENT",
                target_sku_theme="SNACKS_PARTY",
                execution_mode="APPROVAL_REQUIRED",
                approval_ttl_minutes=15,
                trigger_threshold=Decimal("70.00"),
                reset_threshold=Decimal("55.00"),
                cooldown_minutes=120,
                max_multiplier=Decimal("1.80"),
                priority=90,
                is_enabled=True,
            )
            sess.add_all([shadow_rule, approval_rule])
            await sess.commit()

        await _seed_scores(
            {
                "560038": {
                    "spike_score": 84.0,
                    "recommended_multiplier": 1.75,
                    "primary_driver": "Heatwave 42C",
                    "primary_driver_category": "HEAT",
                },
                "560066": {
                    "spike_score": 84.0,
                    "recommended_multiplier": 1.75,
                    "primary_driver": "IPL Match Surge",
                    "primary_driver_category": "EVENT",
                },
            },
            now_utc=base_now,
        )
        res_auto = await evaluate_all_pins(
            factory,
            settings=settings,
            analytics_repo=repo,
            dispatcher=dispatcher,
            now_utc=base_now + timedelta(minutes=215),
        )
        assert res_auto["shadow_simulated"] == 1
        assert res_auto["approvals_queued"] == 1

        async with factory() as sess:
            st_shadow = await sess.get(PinCodeState, "560038")
            assert st_shadow is not None and st_shadow.current_state == "IDLE"
            pending = (
                await sess.execute(
                    select(PendingBoostApproval).where(
                        PendingBoostApproval.pin_code == "560066",
                        PendingBoostApproval.status == "PENDING",
                    )
                )
            ).scalar_one()
            approval_id = pending.approval_id

        # Reject approval -> sets approval_suppressed_until_utc so next eval does NOT re-queue
        rejected, status_code = await process_approval_decision(
            factory,
            approval_id=approval_id,
            decision="REJECT",
            decided_by="ops_lead",
            settings=settings,
            analytics_repo=repo,
            dispatcher=dispatcher,
            now_utc=base_now + timedelta(minutes=216),
        )
        assert status_code == 200 and rejected.status == "REJECTED"

        res_recheck = await evaluate_all_pins(
            factory,
            settings=settings,
            analytics_repo=repo,
            dispatcher=dispatcher,
            now_utc=base_now + timedelta(minutes=217),
        )
        assert res_recheck["approvals_queued"] == 0

        # Outbox Sweeper test: stale PENDING webhook (> 60s old, expired lease) gets delivered
        async with factory() as sess:
            orphan_key = uuid4()
            orphan_log = WebhookAuditLog(
                log_id=uuid4(),
                idempotency_key=orphan_key,
                pin_code="560102",
                city_id="BLR",
                cohort="TREATMENT",
                platform="META",
                sku_theme="GENERAL_SURGE",
                action="BOOST_START",
                spike_score=Decimal("82.00"),
                applied_multiplier=Decimal("1.65"),
                request_payload={
                    "daily_budget": 825000,
                    "status": "ACTIVE",
                    "targeting": {"geo_locations": {"zips": [{"key": "IN:560102"}]}},
                    "geosurge_metadata": {
                        "pin_code": "560102",
                        "action": "BOOST_START",
                        "sku_theme": "GENERAL_SURGE",
                        "multiplier": 1.65,
                        "spike_score": 82.0,
                        "primary_driver": "Recovery Test",
                    },
                },
                delivery_status="PENDING",
                created_at_utc=base_now,
                lease_until_utc=base_now + timedelta(seconds=30),
            )
            sess.add(orphan_log)
            await sess.commit()
            orphan_id = orphan_log.log_id

        sweep_res = await run_outbox_and_approval_sweeper_once(
            factory,
            dispatcher,
            now_utc=base_now + timedelta(minutes=218),
        )
        assert sweep_res["swept_webhooks"] == 1
        async with factory() as sess:
            swept = await sess.get(WebhookAuditLog, orphan_id)
            assert swept is not None and swept.delivery_status == "DELIVERED"

        # ------------------------------------------------------------------
        # 6. Ad Sandbox HMAC tampering rejection (401) & Idempotency dedup (200 deduplicated=true)
        # ------------------------------------------------------------------
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=sandbox_app), base_url="http://sandbox.local"
        ) as sb_client:
            payload_obj = {
                "daily_budget": 750000,
                "status": "ACTIVE",
                "targeting": {"geo_locations": {"zips": [{"key": "IN:560001"}]}},
                "geosurge_metadata": {
                    "pin_code": "560001",
                    "action": "BOOST_START",
                    "sku_theme": "GENERAL_SURGE",
                    "multiplier": 1.5,
                    "spike_score": 80.0,
                },
            }
            raw = canonical_json_bytes(payload_obj)
            bad_resp = await sb_client.post(
                "/v27.0/act_900100/adsets/adset_560001_GENERAL_SURGE",
                content=raw,
                headers={
                    "Content-Type": "application/json",
                    "X-GeoSurge-Signature": "sha256=deadbeef",
                    "Idempotency-Key": str(uuid4()),
                },
            )
            assert bad_resp.status_code == 401

            good_sig = sign_payload_sha256(settings.webhook_secret, raw)
            dup_key = str(uuid4())
            first_resp = await sb_client.post(
                "/v27.0/act_900100/adsets/adset_560001_GENERAL_SURGE",
                content=raw,
                headers={
                    "Content-Type": "application/json",
                    "X-GeoSurge-Signature": good_sig,
                    "Idempotency-Key": dup_key,
                },
            )
            assert first_resp.status_code == 200
            assert first_resp.json()["deduplicated"] is False

            replay_resp = await sb_client.post(
                "/v27.0/act_900100/adsets/adset_560001_GENERAL_SURGE",
                content=raw,
                headers={
                    "Content-Type": "application/json",
                    "X-GeoSurge-Signature": good_sig,
                    "Idempotency-Key": dup_key,
                },
            )
            assert replay_resp.status_code == 200
            assert replay_resp.json()["deduplicated"] is True
