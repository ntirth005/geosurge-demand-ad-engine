"""Zero-dependency Python 3.11 dev/preview server for GeoSurge on port 3000.

Serves:
  1. Real REST endpoints backed directly by `shared/product_assortment.py`,
     `shared/strategic_planner.py`, and `shared/pincodes.json`
     (`/api/v1/assortment/*`, `/api/v1/strategy/plan/<pin>`, `/api/v1/ingest/*`, `/api/v1/system/health`).
  2. The GeoSurge Strategic Ad Decision Brief, 7–30 Day Roadmap, Unit Economics,
     Supply Chain Replenishment & 12-Source Signal Command Center at `/`.

Runs strictly on the Python 3.11 standard library so AI Studio's preview container
(`npm run dev` on port 3000) boots instantaneously without Docker or external packages.
"""

from __future__ import annotations

import json
import os
import sys
import threading
import time
from datetime import UTC, datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse
from urllib.request import Request, urlopen

# Ensure repo root is importable regardless of working directory
REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.preview_ui import INDEX_HTML  # noqa: E402
from shared import load_pincodes_by_code  # noqa: E402
from shared import load_pincodes_raw as load_pincodes  # noqa: E402
from shared.product_assortment import (  # noqa: E402
    PRODUCT_CATALOG,
    SKU_CATEGORIES,
    SKU_SUBGROUPS,
    generate_synthetic_wms_inventory,
    score_product_ranges_for_pin,
)
from shared.seven_pillar_runtime import (  # noqa: E402
    SIMULATION_PRESETS,
    evaluate_seven_pillar_for_pin,
    inject_simulated_signal,
    refresh_live_web_signals,
    reset_simulated_signals,
)
from shared.signal_envelope import CONNECTOR_REGISTRY  # noqa: E402
from shared.strategic_planner import (  # noqa: E402
    ALL_DATA_SOURCES,
    build_strategic_plan_for_pin,
)

# Live in-memory TTL override stores (mirroring engine/services/assortment_service.py)
_LOCK = threading.Lock()
_WMS_OVERRIDES: dict[str, tuple[float, list[dict[str, Any]]]] = {}
_CLICKSTREAM_OVERRIDES: dict[str, tuple[float, dict[str, Any]]] = {}
_WEATHER_OVERRIDES: dict[str, dict[str, float]] = {}
_TTL_SECONDS = 3600.0

DEFAULT_WEATHER_BY_CITY: dict[str, dict[str, float]] = {
    "BOM": {"precip_mm": 14.5, "apparent_temp_c": 29.0, "us_aqi": 78.0},
    "BLR": {"precip_mm": 6.2, "apparent_temp_c": 24.5, "us_aqi": 68.0},
    "DEL": {"precip_mm": 0.0, "apparent_temp_c": 37.5, "us_aqi": 245.0},
}


def _get_live_wms(pin_code: str) -> list[dict[str, Any]] | None:
    with _LOCK:
        entry = _WMS_OVERRIDES.get(pin_code)
        if not entry:
            return None
        expires_at, rows = entry
        if time.time() > expires_at:
            _WMS_OVERRIDES.pop(pin_code, None)
            return None
        return rows


def _get_live_clickstream(pin_code: str) -> dict[str, Any] | None:
    with _LOCK:
        entry = _CLICKSTREAM_OVERRIDES.get(pin_code)
        if not entry:
            return None
        expires_at, payload = entry
        if time.time() > expires_at:
            _CLICKSTREAM_OVERRIDES.pop(pin_code, None)
            return None
        return payload


_LIVE_WEATHER_CACHE: tuple[float, dict[str, dict[str, Any]]] | None = None
_WEATHER_CACHE_TTL_SEC = 600.0


def _fetch_live_open_meteo_all_pins() -> dict[str, dict[str, Any]]:
    """Fetch real current weather & US AQI for all 30 Indian pins from Open-Meteo (free, no key)."""
    global _LIVE_WEATHER_CACHE
    now_ts = time.time()
    with _LOCK:
        if _LIVE_WEATHER_CACHE and (now_ts - _LIVE_WEATHER_CACHE[0]) < _WEATHER_CACHE_TTL_SEC:
            return _LIVE_WEATHER_CACHE[1]

    pins = load_pincodes()
    lats = ",".join(f"{float(p['lat']):.4f}" for p in pins)
    lons = ",".join(f"{float(p['lon']):.4f}" for p in pins)
    wx_url = (
        "https://api.open-meteo.com/v1/forecast"
        f"?latitude={lats}&longitude={lons}"
        "&current=precipitation,apparent_temperature"
        "&timezone=UTC"
    )
    aqi_url = (
        "https://air-quality-api.open-meteo.com/v1/air-quality"
        f"?latitude={lats}&longitude={lons}"
        "&current=us_aqi"
        "&timezone=UTC"
    )

    fetched: dict[str, dict[str, Any]] = {}
    try:
        wx_req = Request(wx_url, headers={"User-Agent": "GeoSurge/1.0"})
        with urlopen(wx_req, timeout=3.5) as resp:
            wx_payload = json.loads(resp.read().decode("utf-8"))
        wx_list = wx_payload if isinstance(wx_payload, list) else [wx_payload]

        aqi_list: list[dict[str, Any]] = []
        try:
            aqi_req = Request(aqi_url, headers={"User-Agent": "GeoSurge/1.0"})
            with urlopen(aqi_req, timeout=3.5) as resp:
                aqi_payload = json.loads(resp.read().decode("utf-8"))
            aqi_list = aqi_payload if isinstance(aqi_payload, list) else [aqi_payload]
        except Exception:
            aqi_list = []

        for idx, pin in enumerate(pins):
            code = str(pin["pin_code"])
            cur_wx = (wx_list[idx].get("current") or {}) if idx < len(wx_list) else {}
            cur_aqi = (aqi_list[idx].get("current") or {}) if idx < len(aqi_list) else {}
            fetched[code] = {
                "precip_mm": round(float(cur_wx.get("precipitation") or 0.0), 2),
                "apparent_temp_c": round(float(cur_wx.get("apparent_temperature") or 28.0), 1),
                "us_aqi": round(float(cur_aqi.get("us_aqi") or 75.0), 0),
                "data_source": "live:open-meteo",
            }
        with _LOCK:
            _LIVE_WEATHER_CACHE = (now_ts, fetched)
        return fetched
    except Exception:
        return {}


def _get_weather_for_pin(pin_code: str, city_id: str) -> dict[str, Any]:
    with _LOCK:
        custom = _WEATHER_OVERRIDES.get(pin_code)
        if custom:
            return {**custom, "data_source": "simulated:manual_override"}
    live_map = _fetch_live_open_meteo_all_pins()
    if pin_code in live_map:
        return dict(live_map[pin_code])
    fallback = dict(DEFAULT_WEATHER_BY_CITY.get(city_id, {"precip_mm": 2.0, "apparent_temp_c": 30.0, "us_aqi": 95.0}))
    fallback["data_source"] = "fallback:city_profile"
    return fallback


def _evaluate_pin(
    pin_code: str,
    *,
    include_skus: bool = False,
    include_strategy: bool = True,
) -> dict[str, Any]:
    by_code = load_pincodes_by_code()
    meta = by_code.get(pin_code)
    if not meta:
        raise KeyError(f"Unknown pin_code: {pin_code}")
    city_id = str(meta["city_id"])
    now_utc = datetime.now(UTC)
    weather = _get_weather_for_pin(pin_code, city_id)
    live_wms = _get_live_wms(pin_code)
    live_click = _get_live_clickstream(pin_code)
    effective_wms = (
        live_wms
        if live_wms is not None
        else generate_synthetic_wms_inventory(pin_code, city_id, now_utc)
    )

    result = score_product_ranges_for_pin(
        pin_code=pin_code,
        city_id=city_id,
        now_utc=now_utc,
        precip_mm=weather["precip_mm"],
        apparent_temp_c=weather["apparent_temp_c"],
        us_aqi=weather["us_aqi"],
        wms_inventory=effective_wms,
        clickstream_signal=live_click,
    )
    result["zone_name"] = meta["zone_name"]
    result["cohort"] = meta["cohort"]
    result["lat"] = meta["lat"]
    result["lon"] = meta["lon"]
    result["signals"]["weather_aqi"]["data_source"] = str(weather.get("data_source", "fallback:city_profile"))
    if include_skus:
        result["wms_inventory_skus"] = effective_wms

    if include_strategy:
        plan_input = dict(result)
        plan_input["wms_inventory_skus"] = effective_wms
        plan = build_strategic_plan_for_pin(pin_eval=plan_input, now_utc=now_utc)
        brief = plan["ad_brief"]
        result["strategic_verdict"] = brief["verdict"]
        result["strategic_primary_category"] = brief["primary_category"]
        result["real_signal_score"] = brief["real_signal_score"]
        result["expected_demand_lift_pct"] = brief["expected_demand_lift_pct"]
        result["recommended_budget_multiplier"] = brief["recommended_budget_multiplier"]
        result["budget_shift_pct"] = brief["budget_shift_pct"]
        result["stock_buffer_pct"] = brief["stock_buffer_pct"]
        result["primary_offer_title"] = brief["bundle_offer"]["title"]
        result["daily_budget_inr"] = brief["daily_budget_inr"]
        result["expected_net_profit_inr"] = brief["expected_net_profit_inr"]
        if include_skus:
            result["strategic_plan"] = plan
    return result


def _data_sources_payload() -> list[dict[str, Any]]:
    has_live_wms = bool(_WMS_OVERRIDES)
    has_live_click = bool(_CLICKSTREAM_OVERRIDES)
    connector_by_factor = {
        "weather_aqi": "geosurge-connector-weather",
        "sports_schedule": "geosurge-connector-sports",
        "road_traffic": "geosurge-connector-traffic",
        "wms_inventory": "geosurge-connector-wms",
        "pos_market_basket": "geosurge-connector-pos",
        "app_clickstream": "geosurge-connector-clickstream",
        "nearby_events_pois": "geosurge-connector-pois",
        "forward_weather_calendar": "geosurge-connector-events",
        "unit_economics_ledger": "geosurge-connector-market-pulse",
        "supply_chain_leadtime": "geosurge-connector-wms",
        "civic_disruption": "geosurge-connector-civic-news",
        "search_trends": "geosurge-connector-search-trends",
    }
    out: list[dict[str, Any]] = []
    for src in ALL_DATA_SOURCES:
        item = dict(src)
        env_keys = src.get("env_keys") or []
        fid = src["factor_id"]
        item["connector_container"] = connector_by_factor.get(fid, "geosurge-connector-events")
        if fid == "weather_aqi":
            item["active_mode"] = "LIVE_FREE_NO_KEY (Open-Meteo 6h+7d)"
        elif fid == "forward_weather_calendar":
            item["active_mode"] = "LIVE_CALENDAR_PLUS_16D_OUTLOOK"
        elif fid == "wms_inventory":
            item["active_mode"] = "LIVE_WEBHOOK_OVERRIDE" if has_live_wms else "ISOLATED_CONTAINER_WMS"
        elif fid == "app_clickstream":
            item["active_mode"] = "LIVE_WEBHOOK_OVERRIDE" if has_live_click else "ISOLATED_CONTAINER_CLICKSTREAM"
        elif fid == "pos_market_basket":
            item["active_mode"] = "ISOLATED_CONTAINER_POS_STREAM"
        elif fid == "unit_economics_ledger":
            item["active_mode"] = "LIVE_CATALOG_PLUS_MARKET_PULSE"
        elif fid == "supply_chain_leadtime":
            item["active_mode"] = "LIVE_WMS_PLUS_PO_FORECASTER"
        elif env_keys and any(os.getenv(k, "").strip() for k in env_keys):
            item["active_mode"] = "LIVE_API_CONFIGURED"
        else:
            item["active_mode"] = "LIVE_RSS_OR_CAUSAL_FALLBACK"
        out.append(item)
    return out


class GeoSurgePreviewHandler(BaseHTTPRequestHandler):
    """HTTP handler serving the GeoSurge live preview UI and strategic assortment REST endpoints."""

    def log_message(self, format: str, *args: Any) -> None:
        sys.stdout.write(f"[geosurge-preview] {self.address_string()} - {format % args}\n")
        sys.stdout.flush()

    def _send_json(self, payload: Any, status: int = HTTPStatus.OK) -> None:
        raw = json.dumps(payload, default=str).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(raw)

    def _send_html(self, html: str, status: int = HTTPStatus.OK) -> None:
        raw = html.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(raw)

    def _read_json_body(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0") or 0)
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        return json.loads(raw.decode("utf-8"))

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        qs = parse_qs(parsed.query)

        try:
            if path in ("/", "/index.html"):
                self._send_html(INDEX_HTML)
                return

            if path == "/api/v1/system/health":
                self._send_json(
                    {
                        "status": "ok",
                        "mode": "preview_stdlib_strategic_engine",
                        "pincodes_loaded": len(load_pincodes()),
                        "categories": len(SKU_CATEGORIES),
                        "subgroups": len(SKU_SUBGROUPS),
                        "data_sources": len(ALL_DATA_SOURCES),
                        "isolated_connectors": len(CONNECTOR_REGISTRY),
                        "timestamp_utc": datetime.now(UTC).isoformat(),
                    }
                )
                return

            if path == "/api/v1/assortment/data-sources":
                self._send_json(_data_sources_payload())
                return

            if path == "/api/v1/assortment/connectors":
                self._send_json(
                    {
                        "connector_count": len(CONNECTOR_REGISTRY),
                        "connectors": list(CONNECTOR_REGISTRY),
                        "simulation_presets": list(SIMULATION_PRESETS),
                    }
                )
                return

            if path == "/api/v1/assortment/catalog":
                self._send_json(
                    {
                        "total_categories": len(SKU_CATEGORIES),
                        "total_subgroups": len(SKU_SUBGROUPS),
                        "items": [
                            {
                                "sku_id": s.sku_id,
                                "name": s.name,
                                "sku_category": s.sku_category,
                                "sku_subgroup": s.sku_subgroup,
                                "variations": list(s.variations),
                                "mrp_inr": s.mrp_inr,
                                "margin_pct": s.margin_pct,
                                "perishable": s.perishable,
                                "heat_sensitive": s.heat_sensitive,
                                "ad_hook": s.ad_hook,
                            }
                            for s in PRODUCT_CATALOG
                        ],
                    }
                )
                return

            if path == "/api/v1/assortment/recommendations":
                city_id = (qs.get("city_id", ["ALL"])[0] or "ALL").upper()
                pin_code = (qs.get("pin_code", [""])[0] or "").strip()
                if pin_code:
                    items = [_evaluate_pin(pin_code, include_skus=False)]
                else:
                    pins = [
                        p["pin_code"]
                        for p in load_pincodes()
                        if city_id == "ALL" or p["city_id"] == city_id
                    ]
                    items = [_evaluate_pin(pc, include_skus=False) for pc in pins]
                self._send_json({"city_id": city_id, "count": len(items), "items": items})
                return

            if path.startswith("/api/v1/assortment/seven-pillar/"):
                pin_code = path.rsplit("/", 1)[-1].strip()
                by_code = load_pincodes_by_code()
                if pin_code not in by_code:
                    raise KeyError(f"Unknown pin_code: {pin_code}")
                city_id = str(by_code[pin_code]["city_id"])
                weather = _get_weather_for_pin(pin_code, city_id)
                live_wms = _get_live_wms(pin_code)
                payload = evaluate_seven_pillar_for_pin(
                    pin_code=pin_code,
                    weather_override=weather,
                    wms_rows=live_wms,
                    allow_live_network=os.getenv("GEOSURGE_DISABLE_LIVE_WEB", "0") != "1",
                )
                self._send_json(payload)
                return

            if path.startswith("/api/v1/assortment/signals/"):
                pin_code = path.rsplit("/", 1)[-1].strip()
                self._send_json(_evaluate_pin(pin_code, include_skus=True))
                return

            if path.startswith("/api/v1/strategy/plan/"):
                pin_code = path.rsplit("/", 1)[-1].strip()
                evaluated = _evaluate_pin(pin_code, include_skus=True)
                self._send_json(evaluated["strategic_plan"])
                return

            self._send_json({"detail": f"Not found: {path}"}, status=HTTPStatus.NOT_FOUND)
        except KeyError as exc:
            self._send_json({"detail": str(exc)}, status=HTTPStatus.NOT_FOUND)
        except Exception as exc:
            self._send_json({"detail": str(exc)}, status=HTTPStatus.INTERNAL_SERVER_ERROR)

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/")
        try:
            body = self._read_json_body()

            if path == "/api/v1/assortment/refresh-live-signals":
                allow_net = os.getenv("GEOSURGE_DISABLE_LIVE_WEB", "0") != "1"
                _, meta = refresh_live_web_signals(allow_live_network=allow_net)
                pin_code = str(body.get("pin_code") or "").strip()
                response_payload: dict[str, Any] = {"status": "refreshed", **meta}
                if pin_code and pin_code in load_pincodes_by_code():
                    city_id = str(load_pincodes_by_code()[pin_code]["city_id"])
                    response_payload["seven_pillar"] = evaluate_seven_pillar_for_pin(
                        pin_code=pin_code,
                        weather_override=_get_weather_for_pin(pin_code, city_id),
                        wms_rows=_get_live_wms(pin_code),
                        allow_live_network=allow_net,
                    )
                self._send_json(response_payload)
                return

            if path == "/api/v1/assortment/simulate-signal":
                pin_code = str(body.get("pin_code") or "").strip()
                if pin_code not in load_pincodes_by_code():
                    self._send_json({"detail": f"Unknown pin_code: {pin_code}"}, status=HTTPStatus.BAD_REQUEST)
                    return
                allow_net = os.getenv("GEOSURGE_DISABLE_LIVE_WEB", "0") != "1"
                city_id = str(load_pincodes_by_code()[pin_code]["city_id"])

                if body.get("reset"):
                    reset_simulated_signals(pin_code)
                    evaluated = evaluate_seven_pillar_for_pin(
                        pin_code=pin_code,
                        weather_override=_get_weather_for_pin(pin_code, city_id),
                        wms_rows=_get_live_wms(pin_code),
                        allow_live_network=allow_net,
                    )
                    self._send_json({"status": "reset", "pin_code": pin_code, "seven_pillar": evaluated})
                    return

                target_section = body.get("target_section")
                if str(body.get("preset_id") or "").strip().lower() == "stock_drop_veto" and not target_section:
                    # Auto-target the pin's current winning section so the circuit-breaker pivot is immediate!
                    pre_eval = evaluate_seven_pillar_for_pin(
                        pin_code=pin_code,
                        weather_override=_get_weather_for_pin(pin_code, city_id),
                        wms_rows=_get_live_wms(pin_code),
                        allow_live_network=allow_net,
                    )
                    target_section = pre_eval["winner_section"]

                injection_meta = inject_simulated_signal(
                    pin_code=pin_code,
                    preset_id=body.get("preset_id"),
                    target_section=target_section,
                    custom_signal=body.get("custom_signal"),
                )
                evaluated = evaluate_seven_pillar_for_pin(
                    pin_code=pin_code,
                    weather_override=_get_weather_for_pin(pin_code, city_id),
                    wms_rows=_get_live_wms(pin_code),
                    allow_live_network=allow_net,
                )
                self._send_json({**injection_meta, "seven_pillar": evaluated})
                return

            if path == "/api/v1/ingest/wms-inventory":
                pin_code = str(body.get("pin_code") or "").strip()
                if pin_code not in load_pincodes_by_code():
                    self._send_json({"detail": f"Unknown pin_code: {pin_code}"}, status=HTTPStatus.BAD_REQUEST)
                    return
                items = body.get("items") or []
                with _LOCK:
                    _WMS_OVERRIDES[pin_code] = (time.time() + _TTL_SECONDS, items)
                self._send_json({"status": "accepted", "pin_code": pin_code, "items_count": len(items)})
                return

            if path == "/api/v1/ingest/clickstream":
                pin_code = str(body.get("pin_code") or "").strip()
                if pin_code not in load_pincodes_by_code():
                    self._send_json({"detail": f"Unknown pin_code: {pin_code}"}, status=HTTPStatus.BAD_REQUEST)
                    return
                with _LOCK:
                    _CLICKSTREAM_OVERRIDES[pin_code] = (time.time() + _TTL_SECONDS, body)
                self._send_json({"status": "accepted", "pin_code": pin_code})
                return

            if path == "/api/v1/preview/simulate":
                pin_code = str(body.get("pin_code") or "").strip()
                if pin_code not in load_pincodes_by_code():
                    self._send_json({"detail": f"Unknown pin_code: {pin_code}"}, status=HTTPStatus.BAD_REQUEST)
                    return
                if body.get("reset"):
                    with _LOCK:
                        _WEATHER_OVERRIDES.pop(pin_code, None)
                        _WMS_OVERRIDES.pop(pin_code, None)
                        _CLICKSTREAM_OVERRIDES.pop(pin_code, None)
                    reset_simulated_signals(pin_code)
                    self._send_json({"status": "reset", "pin_code": pin_code})
                    return

                if any(k in body for k in ("precip_mm", "apparent_temp_c", "us_aqi")):
                    meta = load_pincodes_by_code()[pin_code]
                    cur = _get_weather_for_pin(pin_code, str(meta["city_id"]))
                    cur["precip_mm"] = float(body.get("precip_mm", cur["precip_mm"]))
                    cur["apparent_temp_c"] = float(body.get("apparent_temp_c", cur["apparent_temp_c"]))
                    cur["us_aqi"] = float(body.get("us_aqi", cur["us_aqi"]))
                    with _LOCK:
                        _WEATHER_OVERRIDES[pin_code] = cur

                oos_cat = body.get("force_oos_category")
                if oos_cat:
                    now_utc = datetime.now(UTC)
                    meta = load_pincodes_by_code()[pin_code]
                    base_wms = _get_live_wms(pin_code) or generate_synthetic_wms_inventory(
                        pin_code, str(meta["city_id"]), now_utc
                    )
                    updated = []
                    for row in base_wms:
                        copy_row = dict(row)
                        if copy_row["sku_category"] == oos_cat:
                            copy_row["available_qty"] = 0
                            copy_row["days_of_cover"] = 0.0
                            copy_row["stock_status"] = "OUT_OF_STOCK"
                            copy_row["data_source"] = "live_override:preview_simulator"
                        updated.append(copy_row)
                    with _LOCK:
                        _WMS_OVERRIDES[pin_code] = (time.time() + _TTL_SECONDS, updated)

                self._send_json({"status": "updated", "pin_code": pin_code})
                return

            self._send_json({"detail": f"Not found: {path}"}, status=HTTPStatus.NOT_FOUND)
        except Exception as exc:
            self._send_json({"detail": str(exc)}, status=HTTPStatus.BAD_REQUEST)


def main() -> None:
    port = int(os.getenv("PORT", "3000"))
    server = ThreadingHTTPServer(("0.0.0.0", port), GeoSurgePreviewHandler)
    print(f"GeoSurge Preview Server listening on http://0.0.0.0:{port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
