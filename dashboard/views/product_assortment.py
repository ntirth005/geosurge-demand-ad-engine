"""View 5: Multi-Factor Product Range Selection & Signal Fusion (Strictly REST-only)."""

from __future__ import annotations

import json
from typing import Any

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.api_client import ApiClientError, GeoSurgeApiClient


def build_pin_assortment_export_df(detail: dict[str, Any]) -> pd.DataFrame:
    """Build a flat export DataFrame for all 13 ranked categories of a pin code."""
    rows: list[dict[str, Any]] = []
    for r in detail.get("recommendations") or []:
        bd = r.get("factor_breakdown") or {}
        top_sg = (r.get("top_subgroups") or [{}])[0]
        rows.append(
            {
                "evaluated_at_utc": detail.get("evaluated_at_utc", ""),
                "pin_code": detail.get("pin_code", ""),
                "city_id": detail.get("city_id", ""),
                "zone_name": detail.get("zone_name", ""),
                "sku_category": r.get("sku_category", ""),
                "composite_score": r.get("composite_score", 0.0),
                "marketing_action": r.get("marketing_action", ""),
                "wms_gate_status": r.get("wms_gate_status", ""),
                "avg_margin_pct": r.get("avg_margin_pct", 0.0),
                "available_units": r.get("available_units", 0),
                "near_expiry_units": r.get("near_expiry_units", 0),
                "top_sku_subgroup": top_sg.get("sku_subgroup", ""),
                "hero_variations": " | ".join(top_sg.get("variations") or []),
                "suggested_ad_headline": r.get("suggested_ad_headline", ""),
                "pts_weather_aqi": bd.get("weather_aqi", 0.0),
                "pts_sports_schedule": bd.get("sports_schedule", 0.0),
                "pts_road_traffic": bd.get("road_traffic", 0.0),
                "pts_app_clickstream": bd.get("app_clickstream", 0.0),
                "pts_pos_market_basket": bd.get("pos_market_basket", 0.0),
                "pts_nearby_events_pois": bd.get("nearby_events_pois", 0.0),
                "pts_wms_inventory_adj": bd.get("wms_inventory_adj", 0.0),
            }
        )
    return pd.DataFrame(rows)


def build_ad_ready_campaign_payload(detail: dict[str, Any]) -> dict[str, Any]:
    """Build a streamlined ad-ready JSON payload for Meta/Google campaign handoff."""
    recs = detail.get("recommendations") or []
    actionable = [
        {
            "sku_category": r["sku_category"],
            "composite_score": r["composite_score"],
            "marketing_action": r["marketing_action"],
            "wms_gate_status": r["wms_gate_status"],
            "suggested_ad_headline": r["suggested_ad_headline"],
            "top_subgroups": r.get("top_subgroups") or [],
            "recommended_bundles": r.get("recommended_bundles") or [],
            "trending_queries": r.get("trending_queries") or [],
        }
        for r in recs
        if r.get("marketing_action") in ("AGGRESSIVE_BOOST", "TARGETED_CROSS_SELL")
    ]
    suppressed_oos = [
        r["sku_category"]
        for r in recs
        if r.get("wms_gate_status") == "SUPPRESSED_OUT_OF_STOCK"
    ]
    return {
        "schema_version": "geosurge.assortment_export.v1",
        "evaluated_at_utc": detail.get("evaluated_at_utc"),
        "pin_code": detail.get("pin_code"),
        "city_id": detail.get("city_id"),
        "zone_name": detail.get("zone_name"),
        "recommended_primary_range": detail.get("recommended_primary_range"),
        "recommended_primary_subgroup": detail.get("recommended_primary_subgroup"),
        "recommended_marketing_action": detail.get("recommended_marketing_action"),
        "suppressed_oos_categories": suppressed_oos,
        "actionable_campaigns": actionable,
    }


def render_product_assortment_view(client: GeoSurgeApiClient, *, city_id: str = "ALL") -> None:
    """Render View 5: 7-factor signal fusion across 13 categories x 39 subcategories."""
    st.subheader("Multi-Factor Product Range & Assortment Engine (13 Categories · 39 Subcategories)")
    st.caption(
        "Fuses Weather/AQI, Official Sports Schedules, Road Traffic, Dark-Store WMS Inventory, "
        "1st-Party POS Market Basket History, Live App Clickstream, and Nearby Events/POIs."
    )

    try:
        sources = client.get_assortment_data_sources()
        rec_payload = client.get_assortment_recommendations(city_id=city_id)
    except ApiClientError as exc:
        st.error(f"Failed loading assortment recommendations from FastAPI: {exc.detail}")
        return

    items: list[dict[str, Any]] = rec_payload.get("items", [])
    if not items:
        st.info("No pin-code assortment recommendations available for the selected filter.")
        return

    with st.expander("External API vs Synthetic Signal Feed Status (7 Factors)", expanded=False):
        if sources:
            src_df = pd.DataFrame(
                [
                    {
                        "Factor": s["name"],
                        "Active Mode": s["active_mode"],
                        "Availability": s["availability"],
                        "Kafka Topic": s["kafka_topic"],
                        "Free Tier / Fallback": s["free_tier"],
                    }
                    for s in sources
                ]
            )
            st.dataframe(src_df, use_container_width=True, hide_index=True)

    pin_map = {
        f"{item['pin_code']} — {item['zone_name']} ({item['city_id']} · Top: {item['recommended_primary_range']})": item["pin_code"]
        for item in items
    }
    selected_label = st.selectbox("Select Pin Code for Deep Signal Breakdown", options=list(pin_map.keys()))
    selected_pin = pin_map[selected_label]

    try:
        detail = client.get_pin_signals(selected_pin)
    except ApiClientError as exc:
        st.error(f"Failed loading detailed signal breakdown for {selected_pin}: {exc.detail}")
        return

    signals = detail.get("signals") or {}
    traffic = signals.get("road_traffic") or {}
    wms_sum = signals.get("wms_summary") or {}
    clickstream = signals.get("app_clickstream") or {}
    sports = signals.get("sports_schedule") or {}
    nearby = signals.get("nearby_events_pois") or {}
    recs: list[dict[str, Any]] = detail.get("recommendations") or []

    c1, c2, c3, c4 = st.columns(4)
    c1.metric(
        "Primary Category (sku_theme)",
        str(detail.get("recommended_primary_range", "—")).replace("_", " "),
        delta=f"Subgroup: {str(detail.get('recommended_primary_subgroup', '—')).replace('_', ' ')}",
        delta_color="off",
    )
    c2.metric("Marketing Action", str(detail.get("recommended_marketing_action", "—")).replace("_", " "))
    c3.metric(
        "Road Traffic Level",
        str(traffic.get("traffic_level", "—")),
        delta=f"+{traffic.get('estimated_rider_delay_min', 0)}m rider delay",
        delta_color="inverse",
    )
    c4.metric(
        "WMS Stock Guard (39 SKUs)",
        f"{wms_sum.get('overstock_near_expiry_skus', 0)} Near-Expiry",
        delta=f"{wms_sum.get('out_of_stock_skus', 0)} OOS blocked",
        delta_color="off",
    )

    # Streamlined 1-Click Exports (Pin CSV, Ad-Ready Campaign JSON, Metro City-Wide CSV)
    exp_pin_df = build_pin_assortment_export_df(detail)
    exp_campaign_json = json.dumps(build_ad_ready_campaign_payload(detail), indent=2)
    exp_metro_df = pd.DataFrame(
        [
            {
                "pin_code": it.get("pin_code", ""),
                "city_id": it.get("city_id", ""),
                "zone_name": it.get("zone_name", ""),
                "recommended_primary_range": it.get("recommended_primary_range", ""),
                "recommended_primary_subgroup": it.get("recommended_primary_subgroup", ""),
                "recommended_marketing_action": it.get("recommended_marketing_action", ""),
                "top_score": (
                    (it.get("recommendations") or [{}])[0].get("composite_score", 0.0)
                ),
                "evaluated_at_utc": it.get("evaluated_at_utc", ""),
            }
            for it in items
        ]
    )
    ex1, ex2, ex3 = st.columns(3)
    ex1.download_button(
        label=f"Export Pin {selected_pin} Assortment (CSV)",
        data=exp_pin_df.to_csv(index=False).encode("utf-8"),
        file_name=f"geosurge_assortment_{selected_pin}.csv",
        mime="text/csv",
        use_container_width=True,
    )
    ex2.download_button(
        label=f"Export Pin {selected_pin} Ad-Ready Payload (JSON)",
        data=exp_campaign_json.encode("utf-8"),
        file_name=f"geosurge_campaign_payload_{selected_pin}.json",
        mime="application/json",
        use_container_width=True,
    )
    ex3.download_button(
        label=f"Export Metro ({city_id}) Summary (CSV)",
        data=exp_metro_df.to_csv(index=False).encode("utf-8"),
        file_name=f"geosurge_metro_assortment_{city_id.lower()}.csv",
        mime="text/csv",
        use_container_width=True,
    )

    if recs:
        factor_rows: list[dict[str, Any]] = []
        for rec in recs:
            bd = rec.get("factor_breakdown") or {}
            for factor_name, pts in bd.items():
                factor_rows.append(
                    {
                        "Product Range": rec["sku_category"],
                        "Factor": factor_name.replace("_", " ").title(),
                        "Score Contribution": float(pts),
                    }
                )
        factor_df = pd.DataFrame(factor_rows)
        fig = px.bar(
            factor_df,
            x="Score Contribution",
            y="Product Range",
            color="Factor",
            orientation="h",
            title=f"7-Factor Product Range Attribution (13 Categories) — {detail['zone_name']} ({selected_pin})",
            barmode="relative",
        )
        fig.update_layout(height=460, margin=dict(l=10, r=10, t=42, b=10))
        st.plotly_chart(fig, use_container_width=True)

    tab_ranges, tab_baskets, tab_click, tab_ext, tab_wms = st.tabs(
        [
            "Ranked Product Ranges & Subcategories",
            "POS Market Basket Bundles",
            "App Search & Clickstream",
            "Sports, Traffic & Nearby POIs",
            "Dark-Store WMS Stock (39 Subgroups)",
        ]
    )

    with tab_ranges:
        range_df = pd.DataFrame(
            [
                {
                    "Category (sku_theme)": r["sku_category"],
                    "Score": r["composite_score"],
                    "Avg Margin %": r.get("avg_margin_pct", 0.0),
                    "Action": r["marketing_action"],
                    "WMS Gate": r["wms_gate_status"],
                    "Top Subcategory (sku_subgroup)": (
                        r["top_subgroups"][0]["sku_subgroup"] if r.get("top_subgroups") else "—"
                    ),
                    "Hero Variations": (
                        ", ".join(r["top_subgroups"][0].get("variations", []))
                        if r.get("top_subgroups")
                        else "—"
                    ),
                    "Suggested Ad Headline": r["suggested_ad_headline"],
                }
                for r in recs
            ]
        )
        st.dataframe(range_df, use_container_width=True, hide_index=True)

        st.markdown("**Subcategory & Product Variation Drilldown**")
        cat_choices = [r["sku_category"] for r in recs]
        chosen_cat = st.selectbox("Inspect Category Subgroups", options=cat_choices)
        chosen_rec = next((r for r in recs if r["sku_category"] == chosen_cat), None)
        if chosen_rec and chosen_rec.get("top_subgroups"):
            sub_df = pd.DataFrame(
                [
                    {
                        "Subcategory (sku_subgroup)": s["sku_subgroup"],
                        "SKU ID": s["sku_id"],
                        "Product Range": s["sku_name"],
                        "Variations (Flavor / Size / Type)": " · ".join(s.get("variations") or []),
                        "Margin %": s["margin_pct"],
                        "Available Qty": s["available_qty"],
                        "Stock Status": s["stock_status"],
                    }
                    for s in chosen_rec["top_subgroups"]
                ]
            )
            st.dataframe(sub_df, use_container_width=True, hide_index=True)

    with tab_baskets:
        basket_rules = (signals.get("pos_market_basket") or {}).get("top_rules") or []
        if basket_rules:
            st.dataframe(pd.DataFrame(basket_rules), use_container_width=True, hide_index=True)
        else:
            st.info("No association rules met minimum support/confidence thresholds.")

    with tab_click:
        st.caption(
            f"Source: `{clickstream.get('data_source', 'synthetic:app_clickstream')}` · "
            f"15m Total Searches: `{clickstream.get('total_searches_15m', 0):,}`"
        )
        tq = clickstream.get("trending_queries") or []
        if tq:
            st.markdown("**Trending Local App Searches (15m)**")
            st.dataframe(pd.DataFrame(tq), use_container_width=True, hide_index=True)
        zr = clickstream.get("zero_result_queries") or []
        if zr:
            st.markdown("**Zero-Result Unmet Demand Queries**")
            st.dataframe(pd.DataFrame(zr), use_container_width=True, hide_index=True)

    with tab_ext:
        col_s, col_t, col_n = st.columns(3)
        with col_s:
            st.markdown("**Official Sports Schedule**")
            st.caption(f"Source: `{sports.get('data_source', '—')}` · Intensity: `{sports.get('sports_intensity', 0.0)}`")
            matches = sports.get("active_matches") or []
            if matches:
                st.dataframe(
                    pd.DataFrame(
                        [
                            {
                                "Match": m["match_name"],
                                "Phase": m["phase"],
                                "Impact": m["effective_intensity"],
                            }
                            for m in matches
                        ]
                    ),
                    use_container_width=True,
                    hide_index=True,
                )
            else:
                st.info("No active or upcoming matches in window.")
        with col_t:
            st.markdown("**Road Traffic Telemetry**")
            st.caption(f"Source: `{traffic.get('data_source', '—')}`")
            st.json(
                {
                    "traffic_level": traffic.get("traffic_level"),
                    "current_speed_kmh": traffic.get("current_speed_kmh"),
                    "free_flow_speed_kmh": traffic.get("free_flow_speed_kmh"),
                    "congestion_index": traffic.get("congestion_index"),
                    "travel_time_ratio": traffic.get("travel_time_ratio"),
                    "estimated_rider_delay_min": traffic.get("estimated_rider_delay_min"),
                }
            )
        with col_n:
            st.markdown("**Nearby Events, Holidays & POIs**")
            st.caption(f"Source: `{nearby.get('data_source', '—')}` · Intensity: `{nearby.get('nearby_intensity', 0.0)}`")
            pois = nearby.get("nearby_pois") or []
            if pois:
                st.dataframe(
                    pd.DataFrame(
                        [
                            {
                                "Venue / POI": p["poi_name"],
                                "Type": p["poi_type"],
                                "Dist (km)": p["distance_km"],
                                "Crowd": p["crowd_index"],
                            }
                            for p in pois
                        ]
                    ),
                    use_container_width=True,
                    hide_index=True,
                )

    with tab_wms:
        wms_skus = detail.get("wms_inventory_skus") or []
        if wms_skus:
            wms_df = pd.DataFrame(wms_skus)
            cat_filter = st.multiselect(
                "Filter WMS Stock by Category",
                options=sorted(wms_df["sku_category"].unique().tolist()),
                default=[],
            )
            if cat_filter:
                wms_df = wms_df[wms_df["sku_category"].isin(cat_filter)]
            wms_df["variations_text"] = wms_df["variations"].apply(
                lambda v: " · ".join(v) if isinstance(v, list) else str(v)
            )
            st.dataframe(
                wms_df[
                    [
                        "sku_id",
                        "sku_category",
                        "sku_subgroup",
                        "sku_name",
                        "variations_text",
                        "available_qty",
                        "reserved_qty",
                        "days_of_cover",
                        "hours_to_expiry",
                        "margin_pct",
                        "stock_status",
                        "data_source",
                    ]
                ],
                use_container_width=True,
                hide_index=True,
            )
