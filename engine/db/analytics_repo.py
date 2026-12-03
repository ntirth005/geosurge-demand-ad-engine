"""Dual-backend analytical repository (`clickhouse` for full stack, `postgres` for Cloud-Lite)."""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from engine.config import EngineSettings, get_settings
from engine.db.clickhouse import get_clickhouse_client
from engine.db.models import (
    OlapGoldDemandScore,
    OlapHotOrdersMinute,
    OlapHourlyActual,
    OlapHourlyAdSpend,
)
from shared import load_pincodes_by_code

logger = logging.getLogger("geosurge.engine.analytics_repo")


def _utc_hour_floor(dt: datetime | None = None) -> datetime:
    base = (dt or datetime.now(timezone.utc)).astimezone(timezone.utc)
    return base.replace(minute=0, second=0, microsecond=0)


class AnalyticsRepository:
    """Unified analytical read/write facade over ClickHouse (`full`) or Postgres (`cloud_lite`)."""

    def __init__(self, settings: EngineSettings | None = None) -> None:
        self.settings = settings or get_settings()

    @property
    def backend(self) -> str:
        return self.settings.analytics_backend

    async def fetch_latest_demand_scores(
        self,
        session: AsyncSession,
        *,
        city_id: str = "ALL",
        horizon_offset_h: int = 0,
    ) -> list[dict[str, Any]]:
        """Return latest `gold_demand_scores` rows for all 30 (or city-filtered) pins."""
        target_hour = _utc_hour_floor() + timedelta(hours=max(0, min(23, horizon_offset_h)))
        city_filter = city_id.upper() if city_id and city_id.upper() != "ALL" else None

        if self.backend == "postgres":
            return await self._fetch_scores_postgres(
                session, target_hour=target_hour, city_filter=city_filter
            )
        return await asyncio.to_thread(
            self._fetch_scores_clickhouse, target_hour=target_hour, city_filter=city_filter
        )

    def _fetch_scores_clickhouse(
        self, *, target_hour: datetime, city_filter: str | None
    ) -> list[dict[str, Any]]:
        client = get_clickhouse_client(self.settings)
        try:
            where_city = "AND city_id = %(city_id)s" if city_filter else ""
            params: dict[str, Any] = {"target_hour": target_hour}
            if city_filter:
                params["city_id"] = city_filter

            exact_sql = f"""
                SELECT
                    city_id, pin_code, zone_name, lat, lon, cohort,
                    forecast_hour_utc, temp_c, precip_mm, us_aqi, event_intensity,
                    predicted_orders, counterfactual_baseline_orders, exogenous_lift_pct,
                    spike_score, recommended_multiplier, primary_driver,
                    primary_driver_category, top_drivers_json, scoring_mode,
                    model_version, scored_at_utc
                FROM geosurge_olap.gold_demand_scores FINAL
                WHERE forecast_hour_utc = %(target_hour)s {where_city}
                ORDER BY spike_score DESC, pin_code ASC
            """
            res = client.query(exact_sql, parameters=params)
            rows = [dict(zip(res.column_names, row)) for row in res.result_rows]
            if rows:
                return rows

            # Fallback: pick closest/latest forecast_hour_utc per pin_code
            fallback_sql = f"""
                SELECT
                    city_id,
                    pin_code,
                    argMax(zone_name, forecast_hour_utc) AS zone_name,
                    argMax(lat, forecast_hour_utc) AS lat,
                    argMax(lon, forecast_hour_utc) AS lon,
                    argMax(cohort, forecast_hour_utc) AS cohort,
                    max(forecast_hour_utc) AS forecast_hour_utc,
                    argMax(temp_c, forecast_hour_utc) AS temp_c,
                    argMax(precip_mm, forecast_hour_utc) AS precip_mm,
                    argMax(us_aqi, forecast_hour_utc) AS us_aqi,
                    argMax(event_intensity, forecast_hour_utc) AS event_intensity,
                    argMax(predicted_orders, forecast_hour_utc) AS predicted_orders,
                    argMax(counterfactual_baseline_orders, forecast_hour_utc) AS counterfactual_baseline_orders,
                    argMax(exogenous_lift_pct, forecast_hour_utc) AS exogenous_lift_pct,
                    argMax(spike_score, forecast_hour_utc) AS spike_score,
                    argMax(recommended_multiplier, forecast_hour_utc) AS recommended_multiplier,
                    argMax(primary_driver, forecast_hour_utc) AS primary_driver,
                    argMax(primary_driver_category, forecast_hour_utc) AS primary_driver_category,
                    argMax(top_drivers_json, forecast_hour_utc) AS top_drivers_json,
                    argMax(scoring_mode, forecast_hour_utc) AS scoring_mode,
                    argMax(model_version, forecast_hour_utc) AS model_version,
                    max(scored_at_utc) AS scored_at_utc
                FROM geosurge_olap.gold_demand_scores FINAL
                WHERE 1=1 {where_city}
                GROUP BY city_id, pin_code
                ORDER BY spike_score DESC, pin_code ASC
            """
            res_fb = client.query(fallback_sql, parameters=params)
            return [dict(zip(res_fb.column_names, row)) for row in res_fb.result_rows]
        except Exception as exc:
            logger.warning("ClickHouse score lookup failed (%s); returning empty score list", exc)
            return []
        finally:
            client.close()

    async def _fetch_scores_postgres(
        self, session: AsyncSession, *, target_hour: datetime, city_filter: str | None
    ) -> list[dict[str, Any]]:
        stmt = select(OlapGoldDemandScore).where(
            OlapGoldDemandScore.forecast_hour_utc == target_hour
        )
        if city_filter:
            stmt = stmt.where(OlapGoldDemandScore.city_id == city_filter)
        stmt = stmt.order_by(OlapGoldDemandScore.spike_score.desc(), OlapGoldDemandScore.pin_code.asc())
        rows = (await session.execute(stmt)).scalars().all()

        if not rows:
            subq = select(
                OlapGoldDemandScore.pin_code,
                func.max(OlapGoldDemandScore.forecast_hour_utc).label("max_hour"),
            )
            if city_filter:
                subq = subq.where(OlapGoldDemandScore.city_id == city_filter)
            subq = subq.group_by(OlapGoldDemandScore.pin_code).subquery()

            fb_stmt = (
                select(OlapGoldDemandScore)
                .join(
                    subq,
                    (OlapGoldDemandScore.pin_code == subq.c.pin_code)
                    & (OlapGoldDemandScore.forecast_hour_utc == subq.c.max_hour),
                )
                .order_by(
                    OlapGoldDemandScore.spike_score.desc(), OlapGoldDemandScore.pin_code.asc()
                )
            )
            rows = (await session.execute(fb_stmt)).scalars().all()

        return [
            {
                "city_id": r.city_id,
                "pin_code": r.pin_code,
                "zone_name": r.zone_name,
                "lat": r.lat,
                "lon": r.lon,
                "cohort": r.cohort,
                "forecast_hour_utc": r.forecast_hour_utc,
                "temp_c": r.temp_c,
                "precip_mm": r.precip_mm,
                "us_aqi": r.us_aqi,
                "event_intensity": r.event_intensity,
                "predicted_orders": r.predicted_orders,
                "counterfactual_baseline_orders": r.counterfactual_baseline_orders,
                "exogenous_lift_pct": r.exogenous_lift_pct,
                "spike_score": r.spike_score,
                "recommended_multiplier": r.recommended_multiplier,
                "primary_driver": r.primary_driver,
                "primary_driver_category": r.primary_driver_category,
                "top_drivers_json": r.top_drivers_json,
                "scoring_mode": r.scoring_mode,
                "model_version": r.model_version,
                "scored_at_utc": r.scored_at_utc,
            }
            for r in rows
        ]

    async def fetch_hot_orders_15m(self, session: AsyncSession) -> dict[str, int]:
        """Return `{pin_code: orders_last_15m}` from `hot_orders_minute`."""
        cutoff = datetime.now(timezone.utc) - timedelta(minutes=15)
        if self.backend == "postgres":
            stmt = (
                select(
                    OlapHotOrdersMinute.pin_code,
                    func.coalesce(func.sum(OlapHotOrdersMinute.order_count), 0),
                )
                .where(OlapHotOrdersMinute.minute_utc >= cutoff)
                .group_by(OlapHotOrdersMinute.pin_code)
            )
            res = await session.execute(stmt)
            return {str(pin): int(cnt or 0) for pin, cnt in res.all()}

        return await asyncio.to_thread(self._fetch_hot_orders_clickhouse, cutoff)

    def _fetch_hot_orders_clickhouse(self, cutoff: datetime) -> dict[str, int]:
        client = get_clickhouse_client(self.settings)
        try:
            res = client.query(
                """
                SELECT pin_code, sum(order_count) AS orders_15m
                FROM geosurge_olap.hot_orders_minute FINAL
                WHERE minute_utc >= %(cutoff)s
                GROUP BY pin_code
                """,
                parameters={"cutoff": cutoff},
            )
            return {str(row[0]): int(row[1] or 0) for row in res.result_rows}
        except Exception as exc:
            logger.warning("ClickHouse hot_orders_15m lookup failed (%s)", exc)
            return {}
        finally:
            client.close()

    async def fetch_incrementality_data(
        self,
        session: AsyncSession,
        *,
        city_id: str = "ALL",
        window_days: int = 7,
    ) -> dict[str, Any]:
        """Fetch pin-level actual GMV, observed hours, ad spend, and hourly trend series."""
        cutoff = datetime.now(timezone.utc) - timedelta(days=max(1, window_days))
        city_filter = city_id.upper() if city_id and city_id.upper() != "ALL" else None
        if self.backend == "postgres":
            return await self._fetch_incrementality_postgres(
                session, cutoff=cutoff, city_filter=city_filter
            )
        return await asyncio.to_thread(
            self._fetch_incrementality_clickhouse, cutoff=cutoff, city_filter=city_filter
        )

    def _fetch_incrementality_clickhouse(
        self, *, cutoff: datetime, city_filter: str | None
    ) -> dict[str, Any]:
        client = get_clickhouse_client(self.settings)
        try:
            where_city = "AND city_id = %(city_id)s" if city_filter else ""
            params: dict[str, Any] = {"cutoff": cutoff}
            if city_filter:
                params["city_id"] = city_filter

            pin_sql = f"""
                SELECT
                    city_id,
                    pin_code,
                    cohort,
                    sum(actual_orders) AS total_orders,
                    sum(actual_gmv_inr) AS total_gmv_inr,
                    count() AS observed_hours,
                    sum(ad_spend_inr) AS total_ad_spend_inr
                FROM geosurge_olap.hourly_actuals_vs_forecast
                WHERE hour_utc >= %(cutoff)s {where_city}
                GROUP BY city_id, pin_code, cohort
            """
            pin_res = client.query(pin_sql, parameters=params)
            pin_rows = [dict(zip(pin_res.column_names, r)) for r in pin_res.result_rows]

            series_sql = f"""
                SELECT
                    hour_utc,
                    cohort,
                    sum(actual_gmv_inr) AS gmv_inr,
                    sum(actual_orders) AS orders,
                    sum(ad_spend_inr) AS ad_spend_inr
                FROM geosurge_olap.hourly_actuals_vs_forecast
                WHERE hour_utc >= %(cutoff)s {where_city}
                GROUP BY hour_utc, cohort
                ORDER BY hour_utc ASC
            """
            ser_res = client.query(series_sql, parameters=params)
            series_rows = [dict(zip(ser_res.column_names, r)) for r in ser_res.result_rows]
            return {"pin_rows": pin_rows, "hourly_series": series_rows}
        except Exception as exc:
            logger.warning("ClickHouse incrementality query failed (%s)", exc)
            return {"pin_rows": [], "hourly_series": []}
        finally:
            client.close()

    async def _fetch_incrementality_postgres(
        self, session: AsyncSession, *, cutoff: datetime, city_filter: str | None
    ) -> dict[str, Any]:
        actual_stmt = select(OlapHourlyActual).where(OlapHourlyActual.hour_utc >= cutoff)
        spend_stmt = select(OlapHourlyAdSpend).where(OlapHourlyAdSpend.hour_utc >= cutoff)
        if city_filter:
            actual_stmt = actual_stmt.where(OlapHourlyActual.city_id == city_filter)
            spend_stmt = spend_stmt.where(OlapHourlyAdSpend.city_id == city_filter)

        actuals = (await session.execute(actual_stmt)).scalars().all()
        spends = (await session.execute(spend_stmt)).scalars().all()

        spend_by_key = {
            (s.pin_code, s.hour_utc): float(s.ad_spend_inr) for s in spends
        }
        pin_agg: dict[str, dict[str, Any]] = {}
        series_agg: dict[tuple[datetime, str], dict[str, Any]] = {}

        for row in actuals:
            spend = spend_by_key.get((row.pin_code, row.hour_utc), 0.0)
            p = pin_agg.setdefault(
                row.pin_code,
                {
                    "city_id": row.city_id,
                    "pin_code": row.pin_code,
                    "cohort": row.cohort,
                    "total_orders": 0,
                    "total_gmv_inr": 0.0,
                    "observed_hours": 0,
                    "total_ad_spend_inr": 0.0,
                },
            )
            p["total_orders"] += int(row.actual_orders)
            p["total_gmv_inr"] += float(row.actual_gmv_inr)
            p["observed_hours"] += 1
            p["total_ad_spend_inr"] += spend

            s_key = (row.hour_utc, row.cohort)
            s = series_agg.setdefault(
                s_key,
                {
                    "hour_utc": row.hour_utc,
                    "cohort": row.cohort,
                    "gmv_inr": 0.0,
                    "orders": 0,
                    "ad_spend_inr": 0.0,
                },
            )
            s["gmv_inr"] += float(row.actual_gmv_inr)
            s["orders"] += int(row.actual_orders)
            s["ad_spend_inr"] += spend

        return {
            "pin_rows": list(pin_agg.values()),
            "hourly_series": sorted(series_agg.values(), key=lambda x: x["hour_utc"]),
        }

    async def record_hourly_ad_spend(
        self,
        session: AsyncSession,
        *,
        city_id: str,
        pin_code: str,
        cohort: str,
        hour_utc: datetime,
        ad_spend_inr: float,
        active_multiplier: float,
    ) -> None:
        """Record incremental ad spend in `hourly_ad_spend` (ClickHouse or Postgres mirror)."""
        now_utc = datetime.now(timezone.utc)
        hour_floor = _utc_hour_floor(hour_utc)

        if self.backend == "postgres":
            existing = await session.get(
                OlapHourlyAdSpend,
                (city_id, cohort, pin_code, hour_floor),
            )
            if existing is None:
                session.add(
                    OlapHourlyAdSpend(
                        city_id=city_id,
                        cohort=cohort,
                        pin_code=pin_code,
                        hour_utc=hour_floor,
                        ad_spend_inr=float(ad_spend_inr),
                        active_multiplier=float(active_multiplier),
                        updated_at_utc=now_utc,
                    )
                )
            else:
                existing.ad_spend_inr = float(existing.ad_spend_inr) + float(ad_spend_inr)
                existing.active_multiplier = float(active_multiplier)
                existing.updated_at_utc = now_utc
            return

        await asyncio.to_thread(
            self._insert_hourly_ad_spend_clickhouse,
            city_id=city_id,
            pin_code=pin_code,
            cohort=cohort,
            hour_utc=hour_floor,
            ad_spend_inr=ad_spend_inr,
            active_multiplier=active_multiplier,
            updated_at_utc=now_utc,
        )

    def _insert_hourly_ad_spend_clickhouse(
        self,
        *,
        city_id: str,
        pin_code: str,
        cohort: str,
        hour_utc: datetime,
        ad_spend_inr: float,
        active_multiplier: float,
        updated_at_utc: datetime,
    ) -> None:
        client = get_clickhouse_client(self.settings)
        try:
            res = client.query(
                """
                SELECT ad_spend_inr
                FROM geosurge_olap.hourly_ad_spend FINAL
                WHERE city_id = %(city_id)s AND cohort = %(cohort)s
                  AND pin_code = %(pin_code)s AND hour_utc = %(hour_utc)s
                LIMIT 1
                """,
                parameters={
                    "city_id": city_id,
                    "cohort": cohort,
                    "pin_code": pin_code,
                    "hour_utc": hour_utc,
                },
            )
            prev_spend = float(res.result_rows[0][0]) if res.result_rows else 0.0
            client.insert(
                "hourly_ad_spend",
                [
                    [
                        city_id,
                        pin_code,
                        cohort,
                        hour_utc,
                        round(prev_spend + float(ad_spend_inr), 2),
                        float(active_multiplier),
                        updated_at_utc,
                    ]
                ],
                column_names=[
                    "city_id",
                    "pin_code",
                    "cohort",
                    "hour_utc",
                    "ad_spend_inr",
                    "active_multiplier",
                    "updated_at_utc",
                ],
            )
        except Exception as exc:
            logger.warning("Failed writing hourly_ad_spend to ClickHouse (%s)", exc)
        finally:
            client.close()

    async def record_hot_order_postgres(
        self,
        session: AsyncSession,
        *,
        city_id: str,
        pin_code: str,
        cohort: str,
        event_ts_utc: datetime,
        order_value_inr: float,
        active_ad_multiplier: float,
    ) -> None:
        """Upsert 1-minute hot order bucket into Postgres Cloud-Lite OLAP mirror."""
        now_utc = datetime.now(timezone.utc)
        minute_floor = event_ts_utc.astimezone(timezone.utc).replace(second=0, microsecond=0)
        hour_floor = _utc_hour_floor(event_ts_utc)

        hot = await session.get(
            OlapHotOrdersMinute, (city_id, pin_code, cohort, minute_floor)
        )
        if hot is None:
            session.add(
                OlapHotOrdersMinute(
                    city_id=city_id,
                    pin_code=pin_code,
                    cohort=cohort,
                    minute_utc=minute_floor,
                    order_count=1,
                    gmv_inr=float(order_value_inr),
                    avg_active_multiplier=float(active_ad_multiplier),
                    updated_at_utc=now_utc,
                )
            )
        else:
            hot.order_count += 1
            hot.gmv_inr += float(order_value_inr)
            hot.avg_active_multiplier = float(active_ad_multiplier)
            hot.updated_at_utc = now_utc

        hourly = await session.get(
            OlapHourlyActual, (city_id, cohort, pin_code, hour_floor)
        )
        if hourly is None:
            session.add(
                OlapHourlyActual(
                    city_id=city_id,
                    cohort=cohort,
                    pin_code=pin_code,
                    hour_utc=hour_floor,
                    actual_orders=1,
                    actual_gmv_inr=float(order_value_inr),
                    avg_active_multiplier=float(active_ad_multiplier),
                    updated_at_utc=now_utc,
                )
            )
        else:
            hourly.actual_orders += 1
            hourly.actual_gmv_inr += float(order_value_inr)
            hourly.avg_active_multiplier = float(active_ad_multiplier)
            hourly.updated_at_utc = now_utc

    async def get_latest_score_age_sec(self, session: AsyncSession) -> float | None:
        """Return seconds elapsed since the newest `scored_at_utc` in `gold_demand_scores`."""
        now_utc = datetime.now(timezone.utc)
        if self.backend == "postgres":
            latest = await session.scalar(select(func.max(OlapGoldDemandScore.scored_at_utc)))
            if latest is None:
                return None
            if latest.tzinfo is None:
                latest = latest.replace(tzinfo=timezone.utc)
            return max(0.0, (now_utc - latest).total_seconds())

        def _query_ch() -> float | None:
            client = get_clickhouse_client(self.settings)
            try:
                res = client.query("SELECT max(scored_at_utc) FROM geosurge_olap.gold_demand_scores")
                val = res.result_rows[0][0] if res.result_rows else None
                if val is None or (isinstance(val, datetime) and val.year < 2000):
                    return None
                if val.tzinfo is None:
                    val = val.replace(tzinfo=timezone.utc)
                return max(0.0, (now_utc - val).total_seconds())
            except Exception:
                return None
            finally:
                client.close()

        return await asyncio.to_thread(_query_ch)


def parse_top_drivers(raw_json: str | None) -> list[dict[str, Any]]:
    """Safely parse `top_drivers_json` from ClickHouse/Postgres into a list of dicts."""
    if not raw_json:
        return []
    try:
        parsed = json.loads(raw_json)
        return parsed if isinstance(parsed, list) else []
    except Exception:
        return []


def build_fallback_pin_score(pin_code: str) -> dict[str, Any]:
    """Provide neutral baseline metadata for a pin when no scored forecast rows exist yet."""
    meta = load_pincodes_by_code().get(pin_code, {})
    return {
        "city_id": meta.get("city_id", "BLR"),
        "pin_code": pin_code,
        "zone_name": meta.get("zone_name", pin_code),
        "lat": float(meta.get("lat", 12.97)),
        "lon": float(meta.get("lon", 77.59)),
        "cohort": meta.get("cohort", "CONTROL"),
        "forecast_hour_utc": _utc_hour_floor(),
        "temp_c": 28.0,
        "precip_mm": 0.0,
        "us_aqi": 60,
        "event_intensity": 0.0,
        "predicted_orders": float(meta.get("baseline_hourly_orders", 150.0)),
        "counterfactual_baseline_orders": float(meta.get("baseline_hourly_orders", 150.0)),
        "exogenous_lift_pct": 0.0,
        "spike_score": 0.0,
        "recommended_multiplier": 1.0,
        "primary_driver": "Normal Baseline",
        "primary_driver_category": "NONE",
        "top_drivers_json": "[]",
        "scoring_mode": "COLD_START_PRIOR",
        "model_version": "unscored",
        "scored_at_utc": _utc_hour_floor(),
    }
