"""ClickHouse HTTP client helper for analytical OLAP queries & ad spend writes."""

from __future__ import annotations

import logging
from typing import Any

from engine.config import EngineSettings, get_settings

logger = logging.getLogger("geosurge.engine.clickhouse")


def get_clickhouse_client(settings: EngineSettings | None = None) -> Any:
    """Create a short-lived ClickHouse HTTP client via `clickhouse-connect`."""
    import clickhouse_connect

    cfg = settings or get_settings()
    return clickhouse_connect.get_client(
        host=cfg.clickhouse_host,
        port=cfg.clickhouse_port,
        database=cfg.clickhouse_db,
        username=cfg.clickhouse_user,
        password=cfg.clickhouse_password,
        connect_timeout=5,
        send_receive_timeout=15,
    )
