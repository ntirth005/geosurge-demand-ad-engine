"""View 4: Geo-Holdout Treatment vs. Control iROAS & Welch's t-test Analyzer."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.api_client import ApiClientError, GeoSurgeApiClient
from dashboard.components.explainers import explain_incrementality


def render_iroas_analytics_view(client: GeoSurgeApiClient, *, city_id: str = "ALL") -> None:
    """Render View 4: Treatment vs. Control GMV curves, iROAS, lift %, and Welch's t-test."""
    st.subheader("Geo-Holdout Incrementality & iROAS Analyzer")

    window_days = st.slider("Analysis Window (Days)", min_value=1, max_value=30, value=7)
    try:
        data = client.get_incrementality(city_id=city_id, window_days=window_days)
    except ApiClientError as exc:
        st.error(f"Failed loading incrementality analytics: {exc.detail}")
        return

    verdict = explain_incrementality(data)
    if verdict["level"] == "success":
        st.success(f"**{verdict['headline']}**\n\n{verdict['detail']}")
    elif verdict["level"] == "warning":
        st.warning(f"**{verdict['headline']}**\n\n{verdict['detail']}")
    else:
        st.info(f"**{verdict['headline']}**\n\n{verdict['detail']}")

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Incremental ROAS", f"{data.get('iroas', 0.0):.2f}x")
    c2.metric("Normalized Lift", f"{data.get('lift_pct', 0.0):+.2f}%")
    c3.metric("Incremental GMV", f"₹{data.get('incremental_gmv', 0.0):,.0f}")
    c4.metric("Incremental Ad Spend", f"₹{data.get('incremental_ad_spend', 0.0):,.0f}")

    p_val = data.get("p_value")
    t_stat = data.get("t_stat")
    is_sig = bool(data.get("is_significant"))
    if p_val is not None and t_stat is not None:
        badge = f"Significant (p={p_val:.4f})" if is_sig else f"Not Sig. (p={p_val:.4f})"
        c5.metric("Welch's t-test", f"t={t_stat:.2f}", delta=badge)
    else:
        c5.metric("Welch's t-test", "Insufficient Data", delta="Needs >=2 pins/cohort")

    series = data.get("hourly_series") or []
    if series:
        ser_df = pd.DataFrame(series)
        ser_df["hour_utc"] = pd.to_datetime(ser_df["hour_utc"])
        ser_df = ser_df.sort_values("hour_utc")
        ser_df["cumulative_gmv_inr"] = ser_df.groupby("cohort")["gmv_inr"].cumsum()

        col_a, col_b = st.columns(2)
        fig_gmv = px.line(
            ser_df,
            x="hour_utc",
            y="cumulative_gmv_inr",
            color="cohort",
            title="Cumulative GMV: Treatment (15 pins) vs. Control (15 pins)",
            color_discrete_map={"TREATMENT": "#2563eb", "CONTROL": "#6b7280"},
        )
        col_a.plotly_chart(fig_gmv, use_container_width=True)

        fig_orders = px.line(
            ser_df,
            x="hour_utc",
            y="orders",
            color="cohort",
            title="Hourly Orders by Holdout Cohort",
            color_discrete_map={"TREATMENT": "#2563eb", "CONTROL": "#6b7280"},
        )
        col_b.plotly_chart(fig_orders, use_container_width=True)
    else:
        st.info("No hourly actuals recorded yet for the selected window.")

    by_city = data.get("by_city") or []
    if by_city:
        st.markdown("### Per-City Geo-Holdout Breakdown")
        st.dataframe(pd.DataFrame(by_city), use_container_width=True, hide_index=True)

    with st.expander("Under the Hood: How GeoSurge Measures Causal Incrementality & iROAS"):
        st.markdown(
            "1. **50/50 Geo-Holdout Split:** Across all 30 Indian metro pin codes, **15 are Treatment** (ads boost during surges) and **15 are matched Control** (ads stay at `1.0x` even during storms).\n"
            "2. **Baseline Normalization:** Because busy neighborhoods naturally sell more than quiet ones, each pin's GMV is divided by its expected normal baseline (`observed_hours × baseline_orders × avg_order_value`) before comparing Treatment vs. Control.\n"
            "3. **Incremental GMV & iROAS:** `Incremental GMV = Treatment GMV − (Expected Treatment Baseline × Control Performance Ratio)`. `iROAS = Incremental GMV ÷ Extra Ad Spend` (only the extra surge spend, not base spend).\n"
            "4. **Welch's t-test (`p < 0.05`):** Runs across pin-level normalized means (not correlated hourly rows) to prove the sales lift is real and not random weather variance."
        )
