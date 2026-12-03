"""Unified System Health Banner consuming `GET /api/v1/system/health`."""

from __future__ import annotations

import streamlit as st

from dashboard.api_client import ApiClientError, GeoSurgeApiClient


def render_health_banner(client: GeoSurgeApiClient) -> None:
    """Render live service status strip across Postgres, ClickHouse, Kafka, Iceberg, SeaweedFS & Sandbox."""
    try:
        health = client.get_system_health()
    except ApiClientError as exc:
        st.error(f"Engine Health Probe Unavailable: {exc.detail}")
        return

    overall = str(health.get("overall_status", "unknown")).upper()
    mode = str(health.get("deployment_mode", "full")).upper()
    age = health.get("latest_score_age_sec")
    age_text = f"{int(age)}s ago" if isinstance(age, (int, float)) else "unscored"

    badge_map = {
        "healthy": "🟢",
        "degraded": "🟡",
        "unhealthy": "🔴",
        "skipped": "⚪",
    }
    services = health.get("services", {})
    parts = [
        f"{badge_map.get(str(info.get('status', '')), '⚪')} **{name.upper()}**: `{info.get('status', 'unknown')}`"
        for name, info in services.items()
    ]
    st.markdown(
        f"**System Status:** `{overall}` · **Mode:** `{mode}` · **Latest ML Score:** `{age_text}`  \n"
        + "  |  ".join(parts)
    )
