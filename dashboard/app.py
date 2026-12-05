"""GeoSurge Streamlit Command Center Entrypoint (Strictly REST-only per Guardrail #9)."""

from __future__ import annotations

import streamlit as st

from dashboard.api_client import GeoSurgeApiClient
from dashboard.components.health_banner import render_health_banner
from dashboard.views.geo_heatmap import render_geo_heatmap_view
from dashboard.views.iroas_analytics import render_iroas_analytics_view
from dashboard.views.product_assortment import render_product_assortment_view
from dashboard.views.rule_builder import render_rule_builder_view
from dashboard.views.under_the_hood import render_under_the_hood_view
from dashboard.views.webhook_audit import render_webhook_audit_view

st.set_page_config(
    page_title="GeoSurge Command Center",
    page_icon="⚡",
    layout="wide",
    initial_sidebar_state="expanded",
)


def main() -> None:
    client = GeoSurgeApiClient()

    st.sidebar.title("⚡ GeoSurge")
    st.sidebar.caption("Hyper-Local Demand & Automated Ad-Trigger Engine")

    city_id = st.sidebar.selectbox(
        "Metro Filter",
        options=["ALL", "BLR", "BOM", "DEL"],
        index=0,
    )
    selected_view = st.sidebar.radio(
        "Command Center View",
        options=[
            "0. Under the Hood (Live Walkthrough)",
            "1. Geo-Heatmap & SHAP",
            "2. Hysteresis Rules & Approvals",
            "3. Webhook Audit & Ad Sandbox",
            "4. Geo-Holdout iROAS",
            "5. Product Range & Signal Fusion",
        ],
    )
    auto_refresh = st.sidebar.checkbox("Live Auto-Refresh (15s)", value=False)
    st.sidebar.markdown("---")
    st.sidebar.info(
        "**How to read this app:**  \n"
        "• **View 0:** End-to-end live pipeline story  \n"
        "• **View 1:** Map, weather & AI SHAP reasons  \n"
        "• **View 2:** Boost triggers & safety rules  \n"
        "• **View 3:** Signed ad-platform updates  \n"
        "• **View 4:** A/B profit proof (iROAS)  \n"
        "• **View 5:** 7-factor product ranges, 13×39 taxonomy & export"
    )
    st.sidebar.caption(f"API Target: `{client.base_url}`")

    st.title("GeoSurge — Hyper-Local Demand & Ad-Trigger Command Center")

    @st.fragment(run_every=15 if auto_refresh else None)
    def _health_strip() -> None:
        render_health_banner(client)

    _health_strip()
    st.divider()

    if selected_view.startswith("0."):
        @st.fragment(run_every=15 if auto_refresh else None)
        def _walkthrough_fragment() -> None:
            render_under_the_hood_view(client, city_id=city_id)

        _walkthrough_fragment()
    elif selected_view.startswith("1."):
        @st.fragment(run_every=15 if auto_refresh else None)
        def _heatmap_fragment() -> None:
            render_geo_heatmap_view(client, city_id=city_id)

        _heatmap_fragment()
    elif selected_view.startswith("2."):
        render_rule_builder_view(client, city_id=city_id)
    elif selected_view.startswith("3."):
        render_webhook_audit_view(client, city_id=city_id)
    elif selected_view.startswith("4."):
        render_iroas_analytics_view(client, city_id=city_id)
    else:
        render_product_assortment_view(client, city_id=city_id)


if __name__ == "__main__":
    main()
