"""View 0: End-to-End Live 'Under the Hood' Pipeline Walkthrough."""

from __future__ import annotations

from typing import Any

import pandas as pd
import streamlit as st

from dashboard.api_client import ApiClientError, GeoSurgeApiClient
from dashboard.components.explainers import (
    build_pin_under_the_hood_steps,
    explain_incrementality,
    explain_webhook_event,
    format_shap_feature_label,
    to_ist_str,
)


def render_under_the_hood_view(client: GeoSurgeApiClient, *, city_id: str = "ALL") -> None:
    """Render an interactive, plain-English walkthrough of the live GeoSurge pipeline."""
    st.subheader("Under the Hood — Live End-to-End Pipeline Walkthrough")
    st.markdown(
        "This view traces **real live data** flowing through GeoSurge right now—from weather & order ingestion, "
        "to counterfactual ML demand forecasting, to safety guardrails & ad-platform execution, all the way to A/B profit proof."
    )

    try:
        health = client.get_system_health()
        heatmap = client.get_geo_heatmap(city_id=city_id, horizon_offset_h=0)
        rules = client.get_rules(city_id=city_id, enabled_only=False)
        audit_data = client.get_webhook_logs(city_id=city_id, action="ALL", delivery_status="ALL", limit=100)
        campaigns = client.get_sandbox_campaigns()
        inc_data = client.get_incrementality(city_id=city_id, window_days=7)
    except ApiClientError as exc:
        st.error(f"Could not load live pipeline state from engine: {exc.detail}")
        return

    pins: list[dict[str, Any]] = heatmap.get("pins", [])
    logs: list[dict[str, Any]] = audit_data.get("items", [])
    services = health.get("services", {})

    if not pins:
        st.info("No pin-code scores available yet. Start ingestion/scoring or run the monsoon simulator.")
        return

    # ------------------------------------------------------------------
    # 1. Live 4-Stage Pipeline Summary
    # ------------------------------------------------------------------
    st.markdown("### 1. The 4-Stage Live Pipeline Right Now")
    s1, s2, s3, s4 = st.columns(4)

    kafka_info = services.get("kafka", {})
    ch_info = services.get("clickhouse", {})
    score_age = health.get("latest_score_age_sec")
    age_label = f"{int(score_age)}s ago" if isinstance(score_age, (int, float)) else "unscored"

    surging_pins = [p for p in pins if float(p.get("spike_score", 0.0)) >= 75.0]
    active_boost_pins = [p for p in pins if p.get("current_state") == "BOOST_ACTIVE"]
    cooldown_pins = [p for p in pins if p.get("current_state") == "COOLDOWN"]
    enabled_rules = [r for r in rules if r.get("is_enabled")]
    delivered_hooks = [log for log in logs if log.get("delivery_status") == "DELIVERED"]
    control_blocks = [log for log in logs if log.get("action") == "SUPPRESSED_CONTROL"]
    boosted_campaigns = [c for c in campaigns if float(c.get("current_multiplier", 1.0)) > 1.0]

    with s1:
        with st.container(border=True):
            st.markdown("#### ① Data & Storage")
            st.markdown(
                f"- **Kafka Bus:** `{kafka_info.get('status', 'unknown')}` "
                f"(`{kafka_info.get('topics', 0)}` topics)  \n"
                f"- **ClickHouse Hot Rows:** `{ch_info.get('hot_orders_rows', 0):,}`  \n"
                f"- **Last ML Score:** `{age_label}`"
            )
            st.caption("Collects Open-Meteo weather, local events & POS orders in UTC.")

    with s2:
        with st.container(border=True):
            st.markdown("#### ② Counterfactual AI")
            st.markdown(
                f"- **Pins Evaluated:** `{len(pins)}`  \n"
                f"- **Surging (Score ≥ 75):** `{len(surging_pins)}`  \n"
                f"- **Top Spike:** `{pins[0]['pin_code']} ({pins[0]['spike_score']})`"
            )
            st.caption("Compares predicted demand WITH weather vs. normal day WITHOUT weather.")

    with s3:
        with st.container(border=True):
            st.markdown("#### ③ Rules & Guardrails")
            st.markdown(
                f"- **Active Rules:** `{len(enabled_rules)}`  \n"
                f"- **Boost Active / Cooldown:** `{len(active_boost_pins)}` / `{len(cooldown_pins)}`  \n"
                f"- **Control Blocks Logged:** `{len(control_blocks)}`"
            )
            st.caption("Hysteresis prevents flapping; Control & Supply locks protect A/B science & dark stores.")

    with s4:
        with st.container(border=True):
            st.markdown("#### ④ Signed Ads & Proof")
            st.markdown(
                f"- **Delivered Webhooks:** `{len(delivered_hooks)}`  \n"
                f"- **Live Boosted Ad Sets:** `{len(boosted_campaigns)}`  \n"
                f"- **iROAS ({inc_data.get('window_days', 7)}d):** `{inc_data.get('iroas', 0.0):.2f}x`"
            )
            st.caption("Dispatches HMAC-SHA256 updates to Meta/Google & proves lift via Welch's t-test.")

    st.divider()

    # ------------------------------------------------------------------
    # 2. Trace One Pin Code End-to-End
    # ------------------------------------------------------------------
    st.markdown("### 2. Follow One Pin Code Step-by-Step")
    pin_options = {
        f"{p['pin_code']} — {p['zone_name']} ({p['city_id']} | {p['cohort']} | Score {p['spike_score']} | {p['current_state']})": p
        for p in pins
    }
    selected_label = st.selectbox(
        "Pick any pin code to trace everything GeoSurge did for it:",
        options=list(pin_options.keys()),
    )
    selected = pin_options[selected_label]
    pin_code = str(selected["pin_code"])
    trace = build_pin_under_the_hood_steps(selected)

    t1, t2 = st.columns(2)
    with t1:
        with st.container(border=True):
            st.markdown(f"**Step A — Live Inputs ({to_ist_str(selected.get('forecast_hour_utc'))})**")
            st.markdown(trace["signals_summary"])

        with st.container(border=True):
            st.markdown("**Step B — Counterfactual ML Forecast**")
            st.markdown(trace["ml_summary"])
            drivers = selected.get("top_drivers") or []
            if drivers:
                st.markdown("**Why the model predicted extra orders (SHAP attribution):**")
                for d in drivers:
                    feat_name = format_shap_feature_label(str(d.get("feature", "")))
                    impact = float(d.get("shap_impact", 0.0))
                    val = d.get("value", "")
                    st.markdown(f"- `{feat_name}` (value `{val}`): **`{impact:+.1f}` orders/hr**")

    with t2:
        with st.container(border=True):
            st.markdown("**Step C — Guardrails & Hysteresis Decision**")
            for reason in trace["guardrail_reasons"]:
                st.markdown(f"- {reason}")
            st.markdown(f"**Final Engine State:** {trace['decision_summary']}")

        with st.container(border=True):
            st.markdown("**Step D — Ad Sandbox Campaign State (Meta & Google)**")
            pin_camps = [c for c in campaigns if str(c.get("pin_code")) == pin_code]
            if pin_camps:
                for camp in pin_camps:
                    base_inr = float(camp.get("base_budget_paise", 0)) / 100.0
                    curr_inr = float(camp.get("current_budget_paise", 0)) / 100.0
                    mult = float(camp.get("current_multiplier", 1.0))
                    sig_ok = "✅ Verified" if camp.get("last_signature_verified") else "⚪ Baseline / Untouched"
                    st.markdown(
                        f"- **{camp['platform']}** (`{camp['external_adset_id']}`): "
                        f"Budget `₹{base_inr:,.0f}` → **`₹{curr_inr:,.0f}`** (`{mult:.2f}x`) · "
                        f"Theme `{camp['sku_theme']}` · HMAC {sig_ok}"
                    )
            else:
                st.caption("No sandbox campaigns seeded for this pin.")

    pin_logs = [log for log in logs if str(log.get("pin_code")) == pin_code]
    with st.expander(f"Recent Audit Log Trail for Pin {pin_code} ({len(pin_logs)} events)", expanded=bool(pin_logs)):
        if pin_logs:
            for item in pin_logs[:5]:
                st.markdown(f"- `{to_ist_str(item.get('created_at_utc'))}` — {explain_webhook_event(item)}")
        else:
            st.caption("No webhook or suppression events recorded yet for this pin.")

    st.divider()

    # ------------------------------------------------------------------
    # 3. Treatment vs. Control Side-by-Side Comparison + Executive Verdict
    # ------------------------------------------------------------------
    st.markdown("### 3. Why Some Surging Pins Boosted and Others Did Not (Treatment vs. Control)")
    top_t = next((p for p in pins if str(p.get("cohort", "")).upper() == "TREATMENT"), None)
    top_c = next((p for p in pins if str(p.get("cohort", "")).upper() == "CONTROL"), None)

    if top_t and top_c:
        comp_rows = [
            {
                "Metric": "Zone & Pin Code",
                "Top Treatment Pin": f"{top_t['zone_name']} ({top_t['pin_code']})",
                "Top Control Pin": f"{top_c['zone_name']} ({top_c['pin_code']})",
            },
            {
                "Metric": "Weather / Trigger",
                "Top Treatment Pin": f"{top_t['primary_driver']} ({top_t['precip_mm']} mm/hr)",
                "Top Control Pin": f"{top_c['primary_driver']} ({top_c['precip_mm']} mm/hr)",
            },
            {
                "Metric": "ML Spike Score",
                "Top Treatment Pin": f"{top_t['spike_score']} / 100 (+{top_t['exogenous_lift_pct']}% lift)",
                "Top Control Pin": f"{top_c['spike_score']} / 100 (+{top_c['exogenous_lift_pct']}% lift)",
            },
            {
                "Metric": "Engine Decision",
                "Top Treatment Pin": f"{top_t['current_state']} ({top_t['active_multiplier']}x)",
                "Top Control Pin": f"{top_c['current_state']} ({top_c['active_multiplier']}x — Guardrail #8 Blocked)",
            },
            {
                "Metric": "Ad Creative Theme",
                "Top Treatment Pin": str(top_t.get("active_sku_theme") or "Default"),
                "Top Control Pin": str(top_c.get("active_sku_theme") or "Default (Unchanged)"),
            },
        ]
        st.dataframe(pd.DataFrame(comp_rows), use_container_width=True, hide_index=True)

    verdict = explain_incrementality(inc_data)
    st.markdown("### 4. Live Business Conclusion (A/B Incrementality)")
    if verdict["level"] == "success":
        st.success(f"**{verdict['headline']}**\n\n{verdict['detail']}")
    elif verdict["level"] == "warning":
        st.warning(f"**{verdict['headline']}**\n\n{verdict['detail']}")
    else:
        st.info(f"**{verdict['headline']}**\n\n{verdict['detail']}")
