"""Typed httpx client for GeoSurge FastAPI (`engine:8000`). Injects `X-API-Key` server-side."""

from __future__ import annotations

import os
from typing import Any

import httpx


class ApiClientError(RuntimeError):
    """Raised when an API call fails or returns an error status."""

    def __init__(self, status_code: int, detail: str) -> None:
        super().__init__(f"HTTP {status_code}: {detail}")
        self.status_code = status_code
        self.detail = detail


class GeoSurgeApiClient:
    """Strictly decoupled REST client for `engine/` (never connects directly to DBs)."""

    def __init__(
        self,
        base_url: str | None = None,
        api_write_key: str | None = None,
        timeout: float = 10.0,
    ) -> None:
        self.base_url = (
            base_url
            or os.getenv("API_BASE_URL")
            or os.getenv("ENGINE_URL")
            or "http://engine:8000"
        ).rstrip("/")
        self.api_write_key = api_write_key or os.getenv("API_WRITE_KEY", "dev-write-key-change-me")
        self.timeout = timeout

    def _request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        require_write_auth: bool = False,
    ) -> Any:
        headers: dict[str, str] = {}
        if require_write_auth:
            headers["X-API-Key"] = self.api_write_key

        url = f"{self.base_url}{path}"
        try:
            with httpx.Client(timeout=self.timeout) as client:
                resp = client.request(method, url, params=params, json=json_body, headers=headers)
        except httpx.HTTPError as exc:
            raise ApiClientError(503, f"Engine unreachable at {url}: {exc}") from exc

        if resp.status_code >= 400:
            try:
                detail = resp.json().get("detail", resp.text)
            except Exception:
                detail = resp.text
            raise ApiClientError(resp.status_code, str(detail))

        if resp.status_code == 204 or not resp.content:
            return None
        return resp.json()

    def get_geo_heatmap(self, *, city_id: str = "ALL", horizon_offset_h: int = 0) -> dict[str, Any]:
        return self._request(
            "GET",
            "/api/v1/geo/heatmap",
            params={"city_id": city_id, "horizon_offset_h": horizon_offset_h},
        )

    def get_live_spikes(self, *, city_id: str = "ALL", min_score: float = 0.0, limit: int = 30) -> dict[str, Any]:
        return self._request(
            "GET",
            "/api/v1/spikes/live",
            params={"city_id": city_id, "min_score": min_score, "limit": limit},
        )

    def get_rules(self, *, city_id: str = "ALL", enabled_only: bool = False) -> list[dict[str, Any]]:
        data = self._request(
            "GET",
            "/api/v1/rules",
            params={"city_id": city_id, "enabled_only": enabled_only},
        )
        return data.get("rules", [])

    def create_rule(self, payload: dict[str, Any]) -> dict[str, Any]:
        return self._request("POST", "/api/v1/rules", json_body=payload, require_write_auth=True)

    def update_rule(self, rule_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        return self._request("PATCH", f"/api/v1/rules/{rule_id}", json_body=payload, require_write_auth=True)

    def delete_rule(self, rule_id: str) -> None:
        self._request("DELETE", f"/api/v1/rules/{rule_id}", require_write_auth=True)

    def evaluate_rules(self) -> dict[str, Any]:
        return self._request("POST", "/api/v1/rules/evaluate", require_write_auth=True)

    def get_approvals(self, *, status: str = "PENDING", city_id: str = "ALL") -> list[dict[str, Any]]:
        data = self._request(
            "GET",
            "/api/v1/approvals",
            params={"status": status, "city_id": city_id},
        )
        return data.get("items", [])

    def decide_approval(self, approval_id: str, *, decision: str, decided_by: str = "streamlit_operator") -> dict[str, Any]:
        return self._request(
            "POST",
            f"/api/v1/approvals/{approval_id}/decision",
            json_body={"decision": decision, "decided_by": decided_by},
            require_write_auth=True,
        )

    def get_webhook_logs(
        self,
        *,
        city_id: str = "ALL",
        action: str = "ALL",
        delivery_status: str = "ALL",
        limit: int = 50,
    ) -> dict[str, Any]:
        return self._request(
            "GET",
            "/api/v1/webhooks/logs",
            params={
                "city_id": city_id,
                "action": action,
                "delivery_status": delivery_status,
                "limit": limit,
            },
        )

    def replay_webhook(self, log_id: str) -> dict[str, Any]:
        return self._request(
            "POST",
            "/api/v1/webhooks/replay",
            json_body={"log_id": log_id},
            require_write_auth=True,
        )

    def get_sandbox_campaigns(self) -> list[dict[str, Any]]:
        data = self._request("GET", "/api/v1/webhooks/sandbox-campaigns")
        return data.get("campaigns", [])

    def get_incrementality(self, *, city_id: str = "ALL", window_days: int = 7) -> dict[str, Any]:
        return self._request(
            "GET",
            "/api/v1/analytics/incrementality",
            params={"city_id": city_id, "window_days": window_days},
        )

    def get_system_health(self) -> dict[str, Any]:
        return self._request("GET", "/api/v1/system/health")

    def get_assortment_recommendations(
        self, *, city_id: str = "ALL", pin_code: str | None = None
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"city_id": city_id}
        if pin_code:
            params["pin_code"] = pin_code
        return self._request("GET", "/api/v1/assortment/recommendations", params=params)

    def get_pin_signals(self, pin_code: str) -> dict[str, Any]:
        return self._request("GET", f"/api/v1/assortment/signals/{pin_code}")

    def get_assortment_data_sources(self) -> list[dict[str, Any]]:
        data = self._request("GET", "/api/v1/assortment/data-sources")
        return data.get("sources", [])
