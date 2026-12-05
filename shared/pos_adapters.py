"""Plug-and-play POS webhook normalizers for Native, Shopify, Petpooja, and UrbanPiper.

Maps external vendor order payloads into the frozen `OrderEvent` contract (`is_simulated=False`),
attaching GeoSurge's master `city_id` and `cohort` from `shared/pincodes.json`.
"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from shared import load_pincodes_by_code

SUPPORTED_POS_SOURCES = ("native", "shopify", "petpooja", "urbanpiper")

_SKU_KEYWORDS: tuple[tuple[tuple[str, ...], str], ...] = (
    (("umbrella", "raincoat", "poncho", "waterproof", "shoe cover", "rain"), "RAINWEAR_UMBRELLA"),
    (("mosquito", "liquid vaporizer", "repellent", "antiseptic", "bandage", "pain relief", "antacid", "probiotic", "ors powder"), "PHARMA_OTC_WELLNESS"),
    (("n95", "kn95", "air mask", "mask", "air purifier", "hepa", "carbon pre-filter", "electric vaporizer", "inhaler", "lozenge"), "AIR_CARE_HEALTH"),
    (("cold brew", "iced latte", "protein shake", "oats", "muesli", "granola", "peanut butter", "raw honey", "berry jam"), "BREAKFAST_DAIRY_RTE"),
    (("cold coffee", "iced tea", "iced coffee", "ice cream", "chocobar", "tender coconut", "lemon ors", "glucose", "cola", "soda", "tonic", "energy drink", "juice", "lassi", "cooler"), "COLD_DRINKS_ICE_CREAM"),
    (("filter coffee", "chai", "tea", "coffee", "soup", "maggi", "noodles", "khichdi", "pakora", "samosa", "momos", "hot", "biryani", "pizza", "burger"), "HOT_FOOD_BEVERAGE"),
    (("spf", "sunscreen", "aloe vera", "lip balm", "wet wipes", "deodorant", "face wash", "razor", "dry shampoo", "hair wax"), "PERSONAL_CARE_GROOMING"),
    (("power bank", "usb-c", "adapter", "cable", "battery", "batteries", "led bulb", "earphones", "phone mount"), "ELECTRONICS_ACCESSORIES"),
    (("disinfectant", "bathroom cleaner", "detergent", "fabric conditioner", "stain remover", "garbage bag", "drain cleaner"), "CLEANING_HOUSEHOLD"),
    (("diaper", "baby wipes", "infant cereal", "formula", "fruit puree", "dog gravy", "cat dry food", "chew sticks", "pet"), "BABY_PET_CARE"),
    (("agarbatti", "camphor", "diya", "pooja", "mithai", "truffle", "dry fruit", "gift bag", "birthday candle", "balloons"), "SEASONAL_FESTIVAL_GIFTING"),
    (("chips", "snack", "nachos", "popcorn", "brownie", "choco lava", "party ice", "party", "namkeen", "sweets"), "SNACKS_PARTY"),
)


class POSAdapterError(ValueError):
    """Raised when an inbound POS payload is unsupported, malformed, or outside tracked pins."""


def _clean_pin_code(raw_pin: Any) -> str:
    if raw_pin is None:
        raise POSAdapterError("Missing postal/pin code in POS payload")
    digits = re.sub(r"\D", "", str(raw_pin))
    if len(digits) != 6:
        raise POSAdapterError(f"Invalid 6-digit Indian pin code: {raw_pin!r}")
    return digits


def _parse_timestamp_utc(raw_ts: Any) -> datetime:
    if raw_ts is None or raw_ts == "":
        return datetime.now(timezone.utc)
    if isinstance(raw_ts, (int, float)):
        # Handle milliseconds vs seconds epoch
        epoch_sec = float(raw_ts) / 1000.0 if float(raw_ts) > 1e11 else float(raw_ts)
        return datetime.fromtimestamp(epoch_sec, tz=timezone.utc)
    text = str(raw_ts).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError as exc:
        raise POSAdapterError(f"Unparseable order timestamp: {raw_ts!r}") from exc
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def infer_sku_category(item_titles: list[str], explicit_category: str | None = None) -> str:
    """Infer a standardized GeoSurge SkuCategory from explicit vendor tags or item titles."""
    valid_categories = {
        "HOT_FOOD_BEVERAGE",
        "COLD_DRINKS_ICE_CREAM",
        "RAINWEAR_UMBRELLA",
        "AIR_CARE_HEALTH",
        "SNACKS_PARTY",
        "GROCERY_ESSENTIALS",
        "PERSONAL_CARE_GROOMING",
        "PHARMA_OTC_WELLNESS",
        "ELECTRONICS_ACCESSORIES",
        "CLEANING_HOUSEHOLD",
        "BABY_PET_CARE",
        "SEASONAL_FESTIVAL_GIFTING",
        "BREAKFAST_DAIRY_RTE",
    }
    if explicit_category and explicit_category.upper() in valid_categories:
        return explicit_category.upper()
    blob = " ".join(title.lower() for title in item_titles if title)
    for keywords, category in _SKU_KEYWORDS:
        if any(kw in blob for kw in keywords):
            return category
    return "GROCERY_ESSENTIALS"


def _resolve_pin_metadata(pin_code: str, pincode_lookup: dict[str, dict[str, Any]] | None = None) -> dict[str, Any]:
    lookup = pincode_lookup if pincode_lookup is not None else load_pincodes_by_code()
    meta = lookup.get(pin_code)
    if meta is None:
        raise POSAdapterError(f"Pin code {pin_code} is not registered in shared/pincodes.json")
    return meta


def normalize_pos_payload_dict(
    source: str,
    payload: dict[str, Any],
    pincode_lookup: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Normalize a vendor webhook JSON dict into a canonical OrderEvent dictionary."""
    vendor = source.strip().lower()
    if vendor not in SUPPORTED_POS_SOURCES:
        raise POSAdapterError(f"Unsupported POS source '{source}'. Expected one of {SUPPORTED_POS_SOURCES}")

    if vendor == "native":
        pin_code = _clean_pin_code(payload.get("pin_code"))
        meta = _resolve_pin_metadata(pin_code, pincode_lookup)
        order_id = str(payload.get("order_id") or f"ord-{uuid4()}")
        event_ts = _parse_timestamp_utc(payload.get("event_ts_utc"))
        order_value = float(payload.get("order_value_inr", 0.0))
        item_count = int(payload.get("item_count", 1))
        sku_category = infer_sku_category([], payload.get("sku_category"))
        active_mult = float(payload.get("active_ad_multiplier", 1.0))

    elif vendor == "shopify":
        shipping = payload.get("shipping_address") or payload.get("billing_address") or {}
        pin_code = _clean_pin_code(shipping.get("zip"))
        meta = _resolve_pin_metadata(pin_code, pincode_lookup)
        raw_id = payload.get("id") or payload.get("order_number") or uuid4()
        order_id = f"shopify-{raw_id}"
        event_ts = _parse_timestamp_utc(payload.get("created_at") or payload.get("processed_at"))
        order_value = float(payload.get("current_total_price") or payload.get("total_price") or 0.0)
        line_items = payload.get("line_items") or []
        item_count = sum(int(item.get("quantity", 1)) for item in line_items) or 1
        titles = [str(item.get("title") or item.get("name") or "") for item in line_items]
        sku_category = infer_sku_category(titles)
        active_mult = 1.0

    elif vendor == "petpooja":
        props = payload.get("properties") or payload
        customer = props.get("Customer") or payload.get("customer") or {}
        order_block = props.get("Order") or payload.get("order") or {}
        items = props.get("OrderItem") or payload.get("items") or []
        pin_code = _clean_pin_code(
            customer.get("pincode")
            or customer.get("pin_code")
            or order_block.get("pincode")
            or payload.get("pincode")
        )
        meta = _resolve_pin_metadata(pin_code, pincode_lookup)
        raw_id = order_block.get("orderID") or order_block.get("order_id") or payload.get("order_id") or uuid4()
        order_id = f"petpooja-{raw_id}"
        event_ts = _parse_timestamp_utc(order_block.get("created_on") or payload.get("created_on"))
        order_value = float(order_block.get("total") or payload.get("total") or 0.0)
        item_count = sum(int(item.get("quantity", 1)) for item in items) or 1
        titles = [str(item.get("name") or item.get("category_name") or "") for item in items]
        sku_category = infer_sku_category(titles)
        active_mult = 1.0

    else:  # urbanpiper
        order_block = payload.get("order") or {}
        details = order_block.get("details") or {}
        customer = payload.get("customer") or {}
        address = customer.get("address") or {}
        items = order_block.get("items") or []
        pin_code = _clean_pin_code(
            address.get("pin") or address.get("pincode") or address.get("zip") or details.get("pin_code")
        )
        meta = _resolve_pin_metadata(pin_code, pincode_lookup)
        raw_id = details.get("id") or details.get("ext_platforms_id") or uuid4()
        order_id = f"urbanpiper-{raw_id}"
        event_ts = _parse_timestamp_utc(details.get("created"))
        order_value = float(details.get("order_total") or details.get("order_subtotal") or 0.0)
        item_count = sum(int(item.get("quantity", 1)) for item in items) or 1
        titles = [str(item.get("title") or item.get("category") or "") for item in items]
        sku_category = infer_sku_category(titles)
        active_mult = 1.0

    if order_value <= 0.0:
        raise POSAdapterError(f"Order value must be > 0 INR for source '{vendor}' (got {order_value})")

    return {
        "order_id": order_id,
        "event_ts_utc": event_ts,
        "pin_code": pin_code,
        "city_id": meta["city_id"],
        "cohort": meta["cohort"],
        "sku_category": sku_category,
        "order_value_inr": round(order_value, 2),
        "item_count": max(1, item_count),
        "active_ad_multiplier": max(1.0, active_mult),
        "is_simulated": False,
    }


def normalize_pos_payload(
    source: str,
    payload: dict[str, Any],
    pincode_lookup: dict[str, dict[str, Any]] | None = None,
) -> Any:
    """Normalize a vendor POS webhook payload and validate it into an `OrderEvent`."""
    from shared.schemas import OrderEvent

    normalized = normalize_pos_payload_dict(source=source, payload=payload, pincode_lookup=pincode_lookup)
    return OrderEvent.model_validate(normalized)
