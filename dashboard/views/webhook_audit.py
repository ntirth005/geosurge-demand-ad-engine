"""View 3: HMAC Webhook Audit Trail & Built-In Ad Sandbox Campaign Inspector."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from dashboard.api_client import ApiClientError, GeoSurgeApiClient
from dashboard.components.explainers import explain_webhook_event, to_ist_str


def render_webhook_audit_view(client: GeoSurgeApiClient, *, city_id: str = "ALL") -> None:
    """Render View 3: filterable webhook/suppression audit trail, HMAC drawer & Ad Sandbox table."""
    st.subheader("Webhook Audit Trail & Ad Sandbox Inspector")
    with st.expander("Under the Hood: Why GeoSurge Logs Every Webhook & Suppression", expanded=False):
        st.markdown(
            "- **Signed Outbound Webhooks (`DELIVERED`):** When a `TREATMENT` pin triggers or resets a boost, GeoSurge signs the exact JSON bytes with **HMAC-SHA256 (`X-GeoSurge-Signature`)** so Meta/Google know the request wasn't forged, and attaches an **`Idempotency-Key`** so network retries never double-charge your budget.\n"
            "- **Intentional Suppressions (`SUPPRESSED`):** Even when an ad is *blocked* (`SUPPRESSED_CONTROL`, `SUPPRESSED_SUPPLY_CONSTRAINED`, `SUPPRESSED_BUDGET_CAP`), GeoSurge writes an audit record so you can verify why no money was spent.\n"
            "- **Ad Sandbox:** A local Meta v27.0 / Google Ads v26 mock receiver storing live campaign budgets (`base_budget_inr` vs `current_budget_inr`) and verifying signatures."
        )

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
    delivered_cnt = sum(1 for i in items if i.get("delivery_status") == "DELIVERED")
    ctrl_cnt = sum(1 for i in items if i.get("action") == "SUPPRESSED_CONTROL")
    other_supp_cnt = sum(
        1
        for i in items
        if i.get("delivery_status") == "SUPPRESSED" and i.get("action") != "SUPPRESSED_CONTROL"
    )
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Total Matching Events", audit_data.get("total", 0))
    m2.metric("Delivered Webhooks (Shown)", delivered_cnt)
    m3.metric("Control Blocks (Guardrail #8)", ctrl_cnt)
    m4.metric("Supply / Cap / Shadow Blocks", other_supp_cnt)
    st.caption(f"Showing {len(items)} of {audit_data.get('total', 0)} audit events.")

    if items:
        table_rows = []
        for item in items:
            resp_body = item.get("response_body") or {}
            spillover = resp_body.get("recommended_spillover_pins", [])
            table_rows.append(
                {
                    "created_ist": to_ist_str(item["created_at_utc"]),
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

        st.markdown("### Inspect Payload, Plain-English Reason & HMAC Signature")
        for idx, item in enumerate(items[:15]):
            sig = item.get("hmac_signature")
            badge = "✅ HMAC Signed" if sig else "ℹ️ Internal / Suppressed"
            label = (
                f"{to_ist_str(item['created_at_utc'])} · {item['pin_code']} "
                f"({item['platform']}) · {item['action']} [{item['delivery_status']}] · {badge}"
            )
            with st.expander(label, expanded=(idx == 0)):
                st.info(explain_webhook_event(item))
                st.markdown(
                    f"**Log ID:** `{item['log_id']}`  \n"
                    f"**Idempotency-Key (anti-duplicate ID):** `{item['idempotency_key']}`  \n"
                    f"**X-GeoSurge-Signature (HMAC-SHA256):** `{sig or 'N/A (no outbound HTTP call sent)'}`"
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
        camp_df["budget_change_pct"] = ((camp_df["current_budget_inr"] - camp_df["base_budget_inr"]) / camp_df["base_budget_inr"].clip(lower=1.0)) * 100.0
        boosted_cnt = int((camp_df["current_multiplier"] > 1.0).sum())
        st.caption(
            f"**{boosted_cnt}** of **{len(camp_df)}** ad sets across Meta & Google currently have an active surge multiplier (`> 1.0x`). "
            "Control pins remain at `1.0x` (`budget_change_pct = 0%`)."
        )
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
                    "budget_change_pct",
                    "current_multiplier",
                    "last_signature_verified",
                    "updated_at_utc",
                ]
            ],
            use_container_width=True,
            hide_index=True,
        )
