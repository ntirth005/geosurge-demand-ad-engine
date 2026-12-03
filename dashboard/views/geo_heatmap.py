"""View 1: Live Indian Metro Geo-Heatmap, Dark-Store Supply Status & SHAP Drilldown."""

from __future__ import annotations

from typing import Any

import pandas as pd
import plotly.express as px
import pydeck as pdk
import streamlit as st

from dashboard.api_client import ApiClientError, GeoSurgeApiClient
from dashboard.components.explainers import (
    build_pin_under_the_hood_steps,
    format_shap_feature_label,
    to_ist_str,
)

CITY_CENTERS: dict[str, tuple[float, float, float]] = {
    "ALL": (20.9, 76.8, 4.3),
    "BLR": (12.9716, 77.5946, 11.2),
    "BOM": (19.0760, 72.8777, 11.2),
    "DEL": (28.6139, 77.2090, 10.6),
}


def _spike_rgba(score: float) -> list[int]:
    if score >= 75.0:
        return [220, 38, 38, 210]  # Crimson surge
    if score >= 50.0:
        return [245, 158, 11, 200]  # Amber watch
    return [16, 185, 129, 185]  # Emerald baseline


def _cohort_ring_rgba(row: dict[str, Any]) -> list[int]:
    if row.get("is_store_unserviceable") or float(row.get("live_capacity_utilization_pct", 0.0)) >= 85.0:
        return [239, 68, 68, 255]
    if str(row.get("cohort", "")).upper() == "TREATMENT":
        return [37, 99, 235, 240]
    return [107, 114, 128, 220]


def render_geo_heatmap_view(client: GeoSurgeApiClient, *, city_id: str = "ALL") -> None:
    """Render View 1: KPI tiles, PyDeck 30-pin metro map, and SHAP driver waterfall."""
    st.subheader("Live Demand Geo-Heatmap & SHAP Explainability")

    horizon_offset = st.slider(
        "Forecast Horizon Offset (Hours Ahead UTC)", min_value=0, max_value=23, value=0
    )

    try:
        heatmap = client.get_geo_heatmap(city_id=city_id, horizon_offset_h=horizon_offset)
        spikes = client.get_live_spikes(city_id=city_id, min_score=0.0, limit=30)
    except ApiClientError as exc:
        st.error(f"Failed loading geo heatmap from FastAPI: {exc.detail}")
        return

    pins: list[dict[str, Any]] = heatmap.get("pins", [])
    live_items: list[dict[str, Any]] = spikes.get("items", [])
    if not pins:
        st.info("No pin-code scores returned yet.")
        return

    df = pd.DataFrame(pins)
    active_boosts = int((df["current_state"] == "BOOST_ACTIVE").sum())
    max_score = float(df["spike_score"].max())
    total_hot_15m = int(df["hot_orders_15m"].sum())
    supply_alerts = int(
        (
            (df["live_capacity_utilization_pct"] >= 85.0)
            | (df["is_store_unserviceable"] == True)  # noqa: E712
        ).sum()
    )

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Active Boosts", active_boosts)
    col2.metric("Peak Spike Score", f"{max_score:.1f} / 100")
    col3.metric("Live 15m Orders", f"{total_hot_15m:,}")
    col4.metric("Supply Alerts (>=85%)", supply_alerts)

    df["fill_color"] = df["spike_score"].apply(_spike_rgba)
    df["line_color"] = df.apply(lambda r: _cohort_ring_rgba(r.to_dict()), axis=1)
    df["radius_m"] = df["spike_score"].apply(lambda s: 650 + float(s) * 18.0)

    lat, lon, zoom = CITY_CENTERS.get(city_id.upper(), CITY_CENTERS["ALL"])
    map_col, detail_col = st.columns([1.35, 1.0])

    with map_col:
        layer = pdk.Layer(
            "ScatterplotLayer",
            data=df,
            get_position=["lon", "lat"],
            get_fill_color="fill_color",
            get_line_color="line_color",
            get_radius="radius_m",
            line_width_min_pixels=2,
            stroked=True,
            pickable=True,
        )
        view_state = pdk.ViewState(latitude=lat, longitude=lon, zoom=zoom, pitch=20)
        deck = pdk.Deck(
            layers=[layer],
            initial_view_state=view_state,
            tooltip={
                "html": (
                    "<b>{zone_name} ({pin_code})</b><br/>"
                    "Cohort: {cohort} | State: {current_state}<br/>"
                    "Spike Score: {spike_score} | Mult: {active_multiplier}x<br/>"
                    "Driver: {primary_driver} ({primary_driver_category})<br/>"
                    "Util: {live_capacity_utilization_pct}% | ETA: {live_rider_eta_min}m"
                ),
                "style": {"backgroundColor": "#111827", "color": "white"},
            },
        )
        st.pydeck_chart(deck, use_container_width=True)
        st.caption(
            "**Map Legend:** Fill color = Spike severity (🟢 `<50`, 🟠 `50–74`, 🔴 `≥75` surge). "
            "Ring border = Cohort & Supply status (🔵 Treatment eligible for boosts, ⚫ Control strictly locked, 🔴 Store overloaded ≥85%)."
        )

    with detail_col:
        pin_labels = {
            f"{item['pin_code']} — {item['zone_name']} ({item['city_id']}, score {item['spike_score']})": item
            for item in (live_items or pins)
        }
        selected_label = st.selectbox("Inspect Pin Code (SHAP Drivers)", options=list(pin_labels.keys()))
        selected = pin_labels[selected_label]
        trace = build_pin_under_the_hood_steps(selected)

        st.markdown(
            f"**Cohort:** `{selected['cohort']}` · **Scoring Mode:** `{selected['scoring_mode']}`  \n"
            f"**State:** `{selected['current_state']}` · **Active Mult:** `{selected['active_multiplier']}x` · "
            f"**SKU Theme:** `{selected.get('active_sku_theme') or '—'}`  \n"
            f"**Predicted / Counterfactual:** `{selected['predicted_orders']}` vs `{selected['counterfactual_baseline_orders']}` "
            f"(`+{selected['exogenous_lift_pct']}%`)  \n"
            f"**Hot 15m Orders:** `{selected['hot_orders_15m']}` · **Store Util:** `{selected['live_capacity_utilization_pct']}%` · "
            f"**Rider ETA:** `{selected['live_rider_eta_min']} min`"
        )

        with st.container(border=True):
            st.markdown(f"**Under the Hood for `{selected['pin_code']}` ({to_ist_str(selected.get('forecast_hour_utc'))})**")
            st.markdown(f"1. **Weather & Events:** {trace['signals_summary']}")
            st.markdown(f"2. **Counterfactual AI:** {trace['ml_summary']}")
            st.markdown("3. **Guardrails & Decision:**")
            for reason in trace["guardrail_reasons"]:
                st.markdown(f"   - {reason}")
            st.markdown(f"4. **Outcome:** {trace['decision_summary']}")

        drivers = selected.get("top_drivers") or []
        if drivers:
            drv_df = pd.DataFrame(drivers)
            if "shap_impact" in drv_df.columns and "feature" in drv_df.columns:
                drv_df["readable_feature"] = drv_df["feature"].apply(lambda f: format_shap_feature_label(str(f)))
                fig = px.bar(
                    drv_df.sort_values("shap_impact"),
                    x="shap_impact",
                    y="readable_feature",
                    orientation="h",
                    title=f"SHAP Feature Attribution — Extra Orders Above Normal ({selected['primary_driver_category']})",
                    color="shap_impact",
                    color_continuous_scale="RdBu_r",
                )
                fig.update_layout(height=300, margin=dict(l=10, r=10, t=40, b=10), yaxis_title="")
                st.plotly_chart(fig, use_container_width=True)
                st.caption(
                    "Each bar shows how many extra (or fewer) orders/hr the ML model attributed specifically to that weather/event driver compared to a calm baseline day."
                )
        else:
            st.info("No per-feature SHAP drivers available for this pin yet.")

    with st.expander("How to Read the 30-Pin Table Columns"):
        st.markdown(
            "- **cohort:** `TREATMENT` pins can boost ads; `CONTROL` pins never boost so we can measure true ad impact.\n"
            "- **spike_score (0–100):** How much higher predicted demand is vs. a weather-neutral counterfactual baseline.\n"
            "- **recommended_multiplier vs active_multiplier:** What ML recommends vs. what the rule engine actually applied (may be capped by rules, `CONTROL` lock, or `COOLDOWN`).\n"
            "- **hot_orders_15m / live_capacity_utilization_pct:** Real-time order load and dark-store capacity check (blocks ads if `>= 85%` or ETA `> 35m`)."
        )

    st.dataframe(
        df[
            [
                "city_id",
                "pin_code",
                "zone_name",
                "cohort",
                "spike_score",
                "recommended_multiplier",
                "primary_driver_category",
                "scoring_mode",
                "current_state",
                "active_multiplier",
                "hot_orders_15m",
                "live_capacity_utilization_pct",
                "live_rider_eta_min",
            ]
        ],
        use_container_width=True,
        hide_index=True,
    )
