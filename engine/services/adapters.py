"""Pluggable Meta Marketing v27.0 & Google Ads v26 payload adapters (Doc 4 Section 4.5)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any
from uuid import NAMESPACE_DNS, UUID, uuid5

from engine.config import EngineSettings


@dataclass(frozen=True)
class PreparedWebhookRequest:
    """Resolved outbound webhook target URL, headers, and JSON body."""

    platform: str
    url: str
    headers: dict[str, str]
    payload: dict[str, Any]
    idempotency_key: UUID
    sku_theme: str


def compute_idempotency_key(
    *,
    rule_id: UUID | str | None,
    pin_code: str,
    hour_bucket_utc: str,
    action: str,
    platform: str,
    state_seq: int,
) -> UUID:
    """Deterministic UUIDv5 idempotency key per Doc 1 Section 1.5 & Doc 4 Section 4.5."""
    raw = f"{rule_id or 'none'}:{pin_code}:{hour_bucket_utc}:{action}:{platform}:{state_seq}"
    return uuid5(NAMESPACE_DNS, raw)


def expand_platforms(platform_setting: str) -> list[str]:
    """Expand `'BOTH'` into `['META', 'GOOGLE']`, preserving single-platform selections."""
    upper = platform_setting.upper()
    if upper == "BOTH":
        return ["META", "GOOGLE"]
    if upper in ("META", "GOOGLE"):
        return [upper]
    raise ValueError(f"Unsupported ad platform: {platform_setting}")


class AdPlatformAdapter:
    """Builds Meta v27.0 and Google Ads v26 payloads for `sandbox` or `live` targets."""

    def __init__(self, settings: EngineSettings) -> None:
        self.settings = settings

    def _base_sandbox_url(self) -> str:
        if self.settings.cloud_lite_embed_sandbox:
            return "http://sandbox.local"
        return self.settings.ad_sandbox_url.rstrip("/")

    def build_request(
        self,
        *,
        platform: str,
        pin_code: str,
        action: str,
        sku_theme: str,
        multiplier: float,
        daily_base_budget_inr: float,
        spike_score: float,
        primary_driver: str,
        idempotency_key: UUID,
    ) -> PreparedWebhookRequest:
        """Build canonical platform payload + endpoint URL for Meta v27.0 or Google Ads v26."""
        upper_platform = platform.upper()
        effective_mult = 1.0 if action == "BOOST_RESET" else round(float(multiplier), 2)
        daily_budget_inr = round(float(daily_base_budget_inr) * effective_mult, 2)
        daily_budget_paise = int(round(daily_budget_inr * 100))

        metadata: dict[str, Any] = {
            "pin_code": pin_code,
            "action": action,
            "sku_theme": sku_theme,
            "multiplier": effective_mult,
            "spike_score": round(float(spike_score), 2),
            "primary_driver": primary_driver,
        }

        if upper_platform == "META":
            payload: dict[str, Any] = {
                "daily_budget": daily_budget_paise,
                "status": "ACTIVE",
                "targeting": {
                    "geo_locations": {"zips": [{"key": f"IN:{pin_code}"}]},
                },
                "geosurge_metadata": metadata,
            }
            if self.settings.webhook_target_mode == "live":
                act_id = self.settings.meta_ad_account_id or "900100"
                url = f"https://graph.facebook.com/v27.0/act_{act_id}/adsets/adset_{pin_code}_{sku_theme}"
                headers = {"Authorization": f"Bearer {self.settings.meta_system_user_token}"}
            else:
                url = f"{self._base_sandbox_url()}/v27.0/act_900100/adsets/adset_{pin_code}_{sku_theme}"
                headers = {}
            return PreparedWebhookRequest(
                platform="META",
                url=url,
                headers=headers,
                payload=payload,
                idempotency_key=idempotency_key,
                sku_theme=sku_theme,
            )

        if upper_platform == "GOOGLE":
            amount_micros = str(int(round(daily_budget_inr * 1_000_000)))
            cust_id = (
                self.settings.google_ads_customer_id
                if self.settings.webhook_target_mode == "live" and self.settings.google_ads_customer_id
                else "900200"
            )
            payload = {
                "operations": [
                    {
                        "update": {
                            "resourceName": f"customers/{cust_id}/campaignBudgets/budget_{pin_code}_{sku_theme}",
                            "amountMicros": amount_micros,
                        },
                        "updateMask": "amount_micros",
                    }
                ],
                "geosurge_metadata": metadata,
            }
            if self.settings.webhook_target_mode == "live":
                url = f"https://googleads.googleapis.com/v26/customers/{cust_id}/campaignBudgets:mutate"
                headers = {
                    "developer-token": self.settings.google_ads_developer_token,
                }
            else:
                url = f"{self._base_sandbox_url()}/v26/customers/900200/campaignBudgets:mutate"
                headers = {}
            return PreparedWebhookRequest(
                platform="GOOGLE",
                url=url,
                headers=headers,
                payload=payload,
                idempotency_key=idempotency_key,
                sku_theme=sku_theme,
            )

        raise ValueError(f"Unsupported platform: {platform}")
