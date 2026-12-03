"""View 2: Hysteresis Rule Configurator, Band Diagram & Pending Approvals Queue."""

from __future__ import annotations

import plotly.graph_objects as go
import streamlit as st

from dashboard.api_client import ApiClientError, GeoSurgeApiClient


def _render_hysteresis_band_chart(trigger: float, reset: float) -> None:
    fig = go.Figure()
    fig.add_hrect(y0=trigger, y1=100, fillcolor="rgba(220,38,38,0.16)", line_width=0, annotation_text="BOOST_ACTIVE Zone")
    fig.add_hrect(y0=reset, y1=trigger, fillcolor="rgba(245,158,11,0.16)", line_width=0, annotation_text="Hysteresis Deadband (Hold State)")
    fig.add_hrect(y0=0, y1=reset, fillcolor="rgba(16,185,129,0.14)", line_width=0, annotation_text="RESET / IDLE Zone")

    sample_hours = list(range(0, 13))
    sample_scores = [42, 58, 71, trigger + 6, trigger + 11, (trigger + reset) / 2, reset + 2, reset - 6, 48, 52, 65, 70, 50]
    fig.add_trace(
        go.Scatter(
            x=sample_hours,
            y=sample_scores,
            mode="lines+markers",
            name="Spike Score Trajectory",
            line=dict(color="#1d4ed8", width=3),
        )
    )
    fig.add_hline(y=trigger, line_dash="dash", line_color="#dc2626", annotation_text=f"Trigger ({trigger:.0f})")
    fig.add_hline(y=reset, line_dash="dash", line_color="#059669", annotation_text=f"Reset ({reset:.0f})")
    fig.update_layout(
        title="Hysteresis Deadband Anti-Flapping Preview",
        xaxis_title="Simulated Hour",
        yaxis_title="Spike Score (0–100)",
        yaxis_range=[0, 100],
        height=320,
        margin=dict(l=10, r=10, t=40, b=10),
    )
    st.plotly_chart(fig, use_container_width=True)


def render_rule_builder_view(client: GeoSurgeApiClient, *, city_id: str = "ALL") -> None:
    """Render View 2: Hysteresis Rule Builder, Evaluate trigger, and Approval Queue."""
    st.subheader("Hysteresis Rule Configurator & Approval Queue")

    with st.expander("Under the Hood: How the Rule Engine & Guardrails Make Decisions", expanded=False):
        st.markdown(
            "1. **Anti-Flapping Hysteresis State Machine (`IDLE → BOOST_ACTIVE → COOLDOWN → IDLE`):** "
            "A pin starts boosting only when Spike Score crosses **Trigger** (e.g. `75+`), and **stays active** inside the amber deadband until score drops below **Reset** (e.g. `60`). "
            "Once reset, it enters **COOLDOWN** so ad platforms aren't toggled on and off every few minutes.\n"
            "2. **Execution Modes:** `AUTONOMOUS` dispatches immediately; `APPROVAL_REQUIRED` pauses here for human sign-off; `SHADOW` simulates without spending money.\n"
            "3. **Automatic Safety Guardrails:** Even when a rule matches, GeoSurge strictly blocks **`CONTROL`** holdout pins, halts pins whose dark-store utilization hits **`≥ 85%`** or rider ETA **`> 35 min`**, and stops any pin reaching its **`₹2,500` daily incremental budget cap**."
        )

    top_left, top_right = st.columns([1.2, 1.0])
    with top_left:
        if st.button("Evaluate Rules Now", type="primary"):
            try:
                res = client.evaluate_rules()
                st.success(
                    f"Evaluated **{res.get('evaluated_pins', 0)} pins**: "
                    f"**{res.get('boosts_started', 0)}** boosts started · "
                    f"**{res.get('boosts_reset', 0)}** boosts reset · "
                    f"**{res.get('approvals_queued', 0)}** approvals queued · "
                    f"**{res.get('suppressed_control', 0)}** blocked (Control group) · "
                    f"**{res.get('suppressed_supply', 0)}** blocked (Supply limit) · "
                    f"**{res.get('suppressed_budget', 0)}** blocked (Budget cap)."
                )
            except ApiClientError as exc:
                if exc.status_code == 403:
                    st.warning("Read-only demo mode is enabled; evaluations are restricted.")
                else:
                    st.error(f"Evaluation failed: {exc.detail}")

    with top_right:
        st.caption("All mutations authenticate server-side via `X-API-Key` (never exposed to browser).")

    form_col, chart_col = st.columns([1.15, 1.0])
    with form_col:
        with st.form("create_rule_form"):
            name = st.text_input("Rule Name", value="Monsoon Coffee Boost")
            c1, c2 = st.columns(2)
            rule_city = c1.selectbox("City Scope", options=["ALL", "BLR", "BOM", "DEL"])
            pin_code_raw = c2.text_input("Pin Code (optional 6-digit)", value="")
            c3, c4, c5 = st.columns(3)
            platform = c3.selectbox("Platform", options=["BOTH", "META", "GOOGLE"])
            driver_filter = c4.selectbox("Driver Filter", options=["ANY", "RAIN", "HEAT", "AQI", "EVENT"])
            exec_mode = c5.selectbox("Execution Mode", options=["AUTONOMOUS", "APPROVAL_REQUIRED", "SHADOW"])

            sku_theme = st.text_input("Target SKU Theme", value="HOT_BEVERAGES_RAINWEAR")
            t_col, r_col = st.columns(2)
            trigger_threshold = t_col.slider("Trigger Threshold", min_value=40.0, max_value=99.0, value=75.0, step=1.0)
            reset_threshold = r_col.slider("Reset Threshold", min_value=10.0, max_value=89.0, value=60.0, step=1.0)

            m_col, cd_col, ttl_col, prio_col = st.columns(4)
            max_mult = m_col.slider("Max Mult", min_value=1.05, max_value=2.50, value=2.00, step=0.05)
            cooldown_min = cd_col.number_input("Cooldown (m)", min_value=15, max_value=1440, value=120, step=15)
            ttl_min = ttl_col.number_input("Approval TTL (m)", min_value=5, max_value=60, value=15, step=5)
            priority = prio_col.number_input("Priority", min_value=1, max_value=100, value=40, step=1)

            submitted = st.form_submit_button("Create Hysteresis Rule")
            if submitted:
                if reset_threshold > trigger_threshold - 10.0:
                    st.error("Hysteresis rule invalid: Reset Threshold must be <= Trigger Threshold - 10.")
                else:
                    payload = {
                        "name": name.strip(),
                        "city_id": rule_city,
                        "pin_code": pin_code_raw.strip() or None,
                        "platform": platform,
                        "driver_filter": driver_filter,
                        "target_sku_theme": sku_theme.strip(),
                        "execution_mode": exec_mode,
                        "approval_ttl_minutes": int(ttl_min),
                        "trigger_threshold": float(trigger_threshold),
                        "reset_threshold": float(reset_threshold),
                        "cooldown_minutes": int(cooldown_min),
                        "max_multiplier": float(max_mult),
                        "priority": int(priority),
                        "is_enabled": True,
                    }
                    try:
                        created = client.create_rule(payload)
                        st.success(f"Created rule `{created['name']}` ({created['rule_id']})")
                    except ApiClientError as exc:
                        st.error(f"Failed creating rule: {exc.detail}")

    with chart_col:
        _render_hysteresis_band_chart(trigger_threshold, reset_threshold)
        st.caption(
            f"**How this band works:** Boost turns ON when Spike Score ≥ `{trigger_threshold:.0f}`, "
            f"holds steady inside `{reset_threshold:.0f}–{trigger_threshold:.0f}`, and turns OFF only below `{reset_threshold:.0f}`."
        )

    st.divider()
    st.markdown("### Pending Boost Approvals (`APPROVAL_REQUIRED`)")
    try:
        approvals = client.get_approvals(status="PENDING", city_id=city_id)
    except ApiClientError as exc:
        st.error(f"Failed loading approvals: {exc.detail}")
        approvals = []

    if not approvals:
        st.info("No pending boost approvals right now.")
    else:
        for appr in approvals:
            a_id = appr["approval_id"]
            with st.container(border=True):
                cols = st.columns([3.0, 1.0, 1.0])
                cols[0].markdown(
                    f"**{appr['city_id']} · Pin `{appr['pin_code']}`** — "
                    f"Score `{appr['spike_score']}` · `{appr['proposed_multiplier']}x` · "
                    f"Theme `{appr['sku_theme']}` (`{appr['platform']}`)  \n"
                    f"Driver: _{appr['primary_driver']}_ · Projected Hourly Spend: ₹{appr['projected_hourly_spend_inr']:.2f} · "
                    f"Expires: `{appr['expires_at_utc']}`"
                )
                if cols[1].button("Approve", key=f"approve_{a_id}", type="primary"):
                    try:
                        client.decide_approval(a_id, decision="APPROVE")
                        st.success(f"Approved {appr['pin_code']} boost!")
                        st.rerun()
                    except ApiClientError as exc:
                        st.error(exc.detail)
                if cols[2].button("Reject", key=f"reject_{a_id}"):
                    try:
                        client.decide_approval(a_id, decision="REJECT")
                        st.warning(f"Rejected {appr['pin_code']} boost.")
                        st.rerun()
                    except ApiClientError as exc:
                        st.error(exc.detail)

    st.divider()
    st.markdown("### Configured Hysteresis Rules")
    try:
        rules = client.get_rules(city_id=city_id)
    except ApiClientError as exc:
        st.error(f"Failed loading rules: {exc.detail}")
        return

    for rule in rules:
        r_id = rule["rule_id"]
        with st.container(border=True):
            c1, c2, c3 = st.columns([3.2, 0.9, 0.9])
            c1.markdown(
                f"**{rule['name']}** (`{rule['execution_mode']}`) · {'🟢 Enabled' if rule['is_enabled'] else '⚪ Disabled'}  \n"
                f"Scope: `{rule['city_id']}` / `{rule['pin_code'] or 'ALL PINS'}` · "
                f"Platform: `{rule['platform']}` · Driver: `{rule['driver_filter']}` -> `{rule['target_sku_theme']}`  \n"
                f"Trigger >= `{rule['trigger_threshold']}` | Reset < `{rule['reset_threshold']}` | "
                f"Cooldown: `{rule['cooldown_minutes']}m` | Max Mult: `{rule['max_multiplier']}x` | Priority: `{rule['priority']}`  \n"
                f"_Plain English: When `{rule['driver_filter']}` demand hits score `{rule['trigger_threshold']}+`, boost `{rule['platform']}` ads up to `{rule['max_multiplier']}x` for `{rule['target_sku_theme']}` until score drops below `{rule['reset_threshold']}`, then cool down for `{rule['cooldown_minutes']}m`._"
            )
            toggle_label = "Disable" if rule["is_enabled"] else "Enable"
            if c2.button(toggle_label, key=f"toggle_{r_id}"):
                try:
                    client.update_rule(r_id, {"is_enabled": not rule["is_enabled"]})
                    st.rerun()
                except ApiClientError as exc:
                    st.error(exc.detail)
            if c3.button("Delete", key=f"del_{r_id}"):
                try:
                    client.delete_rule(r_id)
                    st.rerun()
                except ApiClientError as exc:
                    st.error(exc.detail)
