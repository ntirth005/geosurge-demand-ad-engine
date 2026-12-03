"""Step 4.3 End-to-End Mumbai Monsoon Storm Flow & Welch's t-test iROAS Verification."""

from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from fastapi.testclient import TestClient
from sqlalchemy import select

from engine.config import EngineSettings
from engine.db.models import (
    OlapGoldDemandScore,
    OlapHourlyActual,
    OlapHourlyAdSpend,
    PinCodeState,
    SandboxAdCampaign,
    WebhookAuditLog,
)
from engine.db.postgres import get_session_factory
from engine.main import create_app
from scripts.simulate_mumbai_monsoon import build_storm_score_row
from shared import load_pincodes_raw
from shared.causal_demand import ad_conversion_lift, compute_demand_factors

IST_ZONE = ZoneInfo("Asia/Kolkata")


async def _seed_monsoon_cohort_burst(*, rain_mm: float = 24.5) -> None:
    now_utc = datetime.now(timezone.utc)
    hour_floor = now_utc.replace(minute=0, second=0, microsecond=0)
    bom_pins = [p for p in load_pincodes_raw() if p["city_id"] == "BOM"]
    factory = get_session_factory()

    async with factory() as sess:
        for idx, p in enumerate(bom_pins):
            row = build_storm_score_row(
                p, rain_mm=rain_mm, forecast_hour_utc=hour_floor, scored_at_utc=now_utc
            )
            sess.add(OlapGoldDemandScore(**row))

            is_treat = p["cohort"] == "TREATMENT"
            mult = 1.85 if is_treat else 1.0
            for h_back in range(1, 25):
                h_dt = hour_floor - timedelta(hours=h_back)
                factors = compute_demand_factors(
                    baseline_hourly_orders=float(p["baseline_hourly_orders"]),
                    ts_utc=h_dt,
                    precip_mm=rain_mm if is_treat else 5.0,
                    apparent_temp_c=27.5,
                    us_aqi=65,
                    event_intensity=0.0,
                )
                pin_jitter = 0.96 + (idx % 5) * 0.02
                orders = max(
                    1,
                    int(round(factors.expected_orders * ad_conversion_lift(mult) * pin_jitter)),
                )
                gmv = round(orders * float(p["avg_order_value_inr"]), 2)
                sess.add(
                    OlapHourlyActual(
                        city_id="BOM",
                        cohort=p["cohort"],
                        pin_code=p["pin_code"],
                        hour_utc=h_dt,
                        actual_orders=orders,
                        actual_gmv_inr=gmv,
                        avg_active_multiplier=mult,
                        updated_at_utc=now_utc,
                    )
                )
                if is_treat:
                    delta_spend = round((5000.0 / 24.0) * (mult - 1.0) * 2.0, 2)
                    sess.add(
                        OlapHourlyAdSpend(
                            city_id="BOM",
                            cohort="TREATMENT",
                            pin_code=p["pin_code"],
                            hour_utc=h_dt,
                            ad_spend_inr=delta_spend,
                            active_multiplier=mult,
                            updated_at_utc=now_utc,
                        )
                    )
        await sess.commit()


def test_e2e_monsoon_flow_treatment_control_and_iroas(tmp_path: Path) -> None:
    """Verify <60s storm -> BOOST_ACTIVE -> Sandbox mutation -> Control isolation -> Welch's t-test lift >15%, p<0.05."""
    db_file = tmp_path / "monsoon_e2e.db"
    settings = EngineSettings(
        app_env="test",
        deployment_mode="cloud_lite",
        analytics_backend="postgres",
        webhook_target_mode="sandbox",
        cloud_lite_embed_sandbox=True,
        database_url=f"sqlite+aiosqlite:///{db_file.as_posix()}",
        api_write_key="test-api-write-key-1234567890",
        internal_service_token="test-internal-token-1234567890",
        webhook_secret="test-webhook-secret-1234567890",
    )
    app = create_app(settings=settings, enable_background_tasks=False)

    with TestClient(app) as client:
        started = time.perf_counter()

        import asyncio

        asyncio.run(_seed_monsoon_cohort_burst(rain_mm=24.5))

        eval_resp = client.post(
            "/internal/evaluate-now",
            headers={"X-Internal-Token": settings.internal_service_token},
        )
        assert eval_resp.status_code == 200
        eval_json = eval_resp.json()
        assert eval_json["boosts_started"] == 5
        assert eval_json["suppressed_control"] == 5

        elapsed_sec = time.perf_counter() - started
        assert elapsed_sec < 60.0

        # Verify 400053 BOOST_ACTIVE + Ad Sandbox mutations, 400058 IDLE + SUPPRESSED_CONTROL
        spikes = {
            item["pin_code"]: item
            for item in client.get("/api/v1/spikes/live", params={"city_id": "BOM"}).json()["items"]
        }
        assert spikes["400053"]["spike_score"] >= 75.0
        assert spikes["400053"]["current_state"] == "BOOST_ACTIVE"
        assert spikes["400053"]["active_sku_theme"] == "HOT_BEVERAGES_RAINWEAR"
        assert spikes["400058"]["current_state"] == "IDLE"

        campaigns = {
            c["campaign_key"]: c
            for c in client.get("/api/v1/webhooks/sandbox-campaigns").json()["campaigns"]
        }
        assert campaigns["META:400053"]["sku_theme"] == "HOT_BEVERAGES_RAINWEAR"
        assert campaigns["META:400053"]["current_budget_paise"] > 500000
        assert campaigns["GOOGLE:400053"]["current_multiplier"] > 1.0
        assert campaigns["META:400058"]["current_budget_paise"] == 500000

        logs = client.get(
            "/api/v1/webhooks/logs",
            params={"city_id": "BOM", "action": "SUPPRESSED_CONTROL"},
        ).json()["items"]
        assert any(item["pin_code"] == "400058" for item in logs)

        # Verify Welch's t-test lift > +15% and p < 0.05 across Mumbai Treatment vs Control
        inc = client.get(
            "/api/v1/analytics/incrementality",
            params={"city_id": "BOM", "window_days": 7},
        ).json()
        assert inc["lift_pct"] > 15.0
        assert inc["p_value"] is not None and inc["p_value"] < 0.05
        assert inc["is_significant"] is True
        assert inc["iroas"] > 1.0
