"""Shared GeoSurge spatial references, Pydantic schemas, causal physics, and POS adapters."""

from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path
from typing import Any

SHARED_DIR = Path(__file__).resolve().parent
PINCODES_PATH = SHARED_DIR / "pincodes.json"
EVENTS_CALENDAR_PATH = SHARED_DIR / "events_calendar_2026.json"


@lru_cache(maxsize=1)
def load_pincodes_raw() -> list[dict[str, Any]]:
    """Load the 30 canonical Indian metro pin codes as raw dictionaries."""
    with PINCODES_PATH.open("r", encoding="utf-8") as fh:
        return json.load(fh)


@lru_cache(maxsize=1)
def load_pincodes_by_code() -> dict[str, dict[str, Any]]:
    """Return a lookup dictionary keyed by 6-digit Indian pin_code."""
    return {row["pin_code"]: row for row in load_pincodes_raw()}


@lru_cache(maxsize=1)
def load_events_calendar_raw() -> list[dict[str, Any]]:
    """Load the curated 2026 Indian festivals and IPL/cricket event windows."""
    with EVENTS_CALENDAR_PATH.open("r", encoding="utf-8") as fh:
        return json.load(fh)
