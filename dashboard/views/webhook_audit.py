"""View 3: HMAC Webhook Audit Trail & Built-In Ad Sandbox Campaign Inspector."""

from __future__ import annotations

from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import pandas as pd
import streamlit as st

from dashboard.api_client import ApiClientError, GeoSurgeApiClient

IST_ZONE = ZoneInfo("Asia/Kolkata")


def _to_ist_str(raw_ts: str) -> str:
    try:
        dt = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(IST_ZONE).strftime("%Y-%m-%d %H:%M:%S IST")
    except Exception:
        return raw_ts


def render_webhook_audit_view(client: GeoSurgeApiClient, *, city_id: str = "ALL") -> None:
    """Render View 3: filterable webhook/suppression audit trail, HMAC drawer & Ad Sandbox table."""
    st.subheader("Webhook Audit Trail & Ad Sandbox Inspector")

    f1, f2, f3 = st.columns(3)
    action_filter = f1.selectbox(
        "Filter Action",
        options=[
            "ALL",
            "BOOST_START",
            "BOOST_RESET",
            "SUPPRESSED_CONTROL",
            "SUPPRESSED_BUDGET_CAP",
            "SUPPRESSED_SUPPLY_CONSTRAINED",
            "SHADOW_SIMULATED",
            "APPROVAL_PENDING",
        ],
    )
    status_filter = f2.selectbox(
        "Delivery Status",
        options=["ALL", "DELIVERED", "SUPPRESSED", "PENDING", "FAILED"],
    )
    limit = f3.number_input("Max Rows", min_value=10, max_value=250, value=50, step=10)

    try:
        audit_data = client.get_webhook_logs(
            city_id=city_id,
            action=action_filter,
            delivery_status=status_filter,
            limit=int(limit),
        )
    except ApiClientError as exc:
        st.error(f"Failed loading webhook audit logs: {exc.detail}")
        audit_data = {"total": 0, "items": []}

    items = audit_data.get("items", [])
    st.caption(f"Showing {len(items)} of {audit_data.get('total', 0)} audit events.")

    if items:
        table_rows = []
        for item in items:
            resp_body = item.get("response_body") or {}
            spillover = resp_body.get("recommended_spillover_pins", [])
            table_rows.append(
                {
                    "created_ist": _to_ist_str(str(item["created_at_utc"])),
                    "city_id": item["city_id"],
                    "pin_code": item["pin_code"],
                    "cohort": item["cohort"],
                    "platform": item["platform"],
                    "sku_theme": item["sku_theme"],
                    "action": item["action"],
                    "spike_score": item["spike_score"],
                    "mult": item["applied_multiplier"],
                    "delivery_status": item["delivery_status"],
                    "http_status": item.get("http_status"),
                    "attempts": item.get("attempt_count", 0),
                    "latency_ms": item.get("latency_ms"),
                    "spillover_pins": ", ".join(spillover) if spillover else "",
                }
            )
        st.dataframe(pd.DataFrame(table_rows), use_container_width=True, hide_index=True)

        st.markdown("### Inspect Payload & HMAC Signature")
        for idx, item in enumerate(items[:15]):
            sig = item.get("hmac_signature")
            badge = "✅ HMAC Signed" if sig else "ℹ️ Internal / Suppressed"
            label = (
                f"{_to_ist_str(str(item['created_at_utc']))} · {item['pin_code']} "
                f"({item['platform']}) · {item['action']} [{item['delivery_status']}] · {badge}"
            )
            with st.expander(label, expanded=(idx == 0)):
                st.markdown(
                    f"**Log ID:** `{item['log_id']}`  \n"
                    f"**Idempotency-Key:** `{item['idempotency_key']}`  \n"
                    f"**X-GeoSurge-Signature:** `{sig or 'N/A'}`"
                )
                c_req, c_resp = st.columns(2)
                c_req.markdown("**Outbound Request Payload**")
                c_req.json(item.get("request_payload") or {})
                c_resp.markdown("**Response / Spillover Context**")
                c_resp.json(item.get("response_body") or {})
                if item.get("delivery_status") in ("FAILED", "PENDING") and item.get("action") in (
                    "BOOST_START",
                    "BOOST_RESET",
                ):
                    if st.button("Replay Webhook", key=f"replay_{item['log_id']}"):
                        try:
                            replayed = client.replay_webhook(item["log_id"])
                            st.success(f"Replayed -> {replayed['delivery_status']} (HTTP {replayed.get('http_status')})")
                            st.rerun()
                        except ApiClientError as exc:
                            st.error(exc.detail)
    else:
        st.info("No webhook audit entries match the selected filters.")

    st.divider()
    st.markdown("### Live Ad Sandbox Campaign State (`Meta v27.0` & `Google Ads v26`)")
    try:
        campaigns = client.get_sandbox_campaigns()
    except ApiClientError as exc:
        st.error(f"Failed loading sandbox campaigns: {exc.detail}")
        return

    if campaigns:
        camp_df = pd.DataFrame(campaigns)
        camp_df["base_budget_inr"] = camp_df["base_budget_paise"] / 100.0
        camp_df["current_budget_inr"] = camp_df["current_budget_paise"] / 100.0
        st.dataframe(
            camp_df[
                [
                    "campaign_key",
                    "platform",
                    "pin_code",
                    "external_adset_id",
                    "sku_theme",
                    "base_budget_inr",
                    "current_budget_inr",
                    "current_multiplier",
                    "last_signature_verified",
                    "updated_at_utc",
                ]
            ],
            use_container_width=True,
            hide_index=True,
        )
