"""Multi-factor product range & marketing assortment engine for GeoSurge.

Covers the complete 13-category (`sku_theme`) x 39-subcategory (`sku_subgroup`)
Indian quick-commerce taxonomy with concrete product variations (flavor / size / type),
fusing 7 real + synthetic signal feeds:
  1. Weather & Air Quality (Open-Meteo live no-key API)
  2. Official Sports Match Schedules (CricketData / TheSportsDB / Football-Data + curated fallback)
  3. Real-Time Road Traffic (TomTom v4 / HERE v7 + IST rush-hour/rain model)
  4. Dark-Store WMS Inventory Feeds (synthetic + live ERP/WMS webhook ingest)
  5. First-Party POS & Market Basket History (synthetic Apriori lift rules + POS webhooks)
  6. Live App Searches & Clickstream Logs (synthetic + live app telemetry webhook ingest)
  7. Nearby Local Events, Holidays & Venues/POIs (Nager.Date / OSM Overpass / Ticketmaster / PredictHQ + curated POIs)

Implemented strictly with Python standard library modules so pure scoring,
synthetic data generators, market-basket association mining, and live-API
response parsers can be shared across `ingestion/`, `engine/`, `forecasting/`,
and `tests/` without heavy runtime dependencies.

All timestamps are stored and returned in UTC (Guardrail #2); `Asia/Kolkata`
is used strictly for local rush-hour, morning breakfast, and demand windows.
"""

from __future__ import annotations

import hashlib
import math
import random
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from shared import load_pincodes_by_code

IST = ZoneInfo("Asia/Kolkata")


# ==============================================================================
# 1. Web-Verified External API vs Synthetic Data Availability Matrix
# ==============================================================================

DATA_SOURCE_AVAILABILITY: tuple[dict[str, Any], ...] = (
    {
        "factor_id": "weather_aqi",
        "name": "Weather & Air Quality",
        "availability": "LIVE_FREE_NO_KEY",
        "primary_providers": ["Open-Meteo Forecast API", "Open-Meteo Air Quality API"],
        "endpoint_pattern": "https://api.open-meteo.com/v1/forecast (batched 30 pins / 1 call)",
        "free_tier": "10,000 req/day non-commercial, no API key required",
        "fallback_mode": "Deterministic neutral/cached weather profile",
        "kafka_topic": "weather.raw.hourly",
        "env_keys": [],
    },
    {
        "factor_id": "sports_schedules",
        "name": "Official Sports Match Schedules (IPL / Cricket / Football)",
        "availability": "LIVE_API_WITH_SYNTHETIC_FALLBACK",
        "primary_providers": [
            "CricketData.org / CricAPI (IPL & ICC fixtures)",
            "TheSportsDB (free multi-sport schedule key=3/123)",
            "Football-Data.org (major football fixtures)",
            "API-Sports (API-Cricket / API-Football)",
        ],
        "endpoint_pattern": (
            "https://api.cricketdata.org/v1/currentMatches | "
            "https://www.thesportsdb.com/api/v1/json/3/eventsday.php"
        ),
        "free_tier": "CricketData ~100 req/day; TheSportsDB 30 req/min; Football-Data 10 req/min",
        "fallback_mode": "Curated Indian IPL / T20 / ISL metro match calendar",
        "kafka_topic": "signals.sports.schedule",
        "env_keys": ["CRICKETDATA_API_KEY", "THESPORTSDB_API_KEY", "FOOTBALL_DATA_API_KEY"],
    },
    {
        "factor_id": "road_traffic",
        "name": "Real-Time Road Traffic & Congestion",
        "availability": "LIVE_API_WITH_SYNTHETIC_FALLBACK",
        "primary_providers": [
            "TomTom Traffic Flow Segment Data API v4 (no CC free tier)",
            "HERE Traffic Flow API v7 (freemium)",
            "Google Maps Routes API (requires billing profile)",
        ],
        "endpoint_pattern": (
            "https://api.tomtom.com/traffic/services/4/flowSegmentData/absolute/10/json | "
            "https://data.traffic.hereapi.com/v7/flow"
        ),
        "free_tier": "TomTom ~20k-50k/mo no CC; HERE freemium pool; Google per-SKU free quota w/ CC",
        "fallback_mode": "Deterministic IST rush-hour + rainfall congestion model",
        "kafka_topic": "signals.road.traffic",
        "env_keys": ["TOMTOM_API_KEY", "HERE_API_KEY"],
    },
    {
        "factor_id": "wms_inventory",
        "name": "Dark-Store WMS Inventory Feeds",
        "availability": "SYNTHETIC_PLUS_WEBHOOK_INGEST",
        "primary_providers": [
            "No open public live corporate WMS feed exists (proprietary dark-store stock)",
            "Supported via POST /api/v1/ingest/wms-inventory (ERP/WMS push) + deterministic synthetic feed",
        ],
        "endpoint_pattern": "POST /api/v1/ingest/wms-inventory (live ERP/WMS) or synthetic generator",
        "free_tier": "100% local synthetic 39-subgroup dark-store SKU ledger; plug-and-play webhook for real WMS",
        "fallback_mode": "Per-pin SKU & subgroup stock, days-of-cover, stockout & near-expiry simulator",
        "kafka_topic": "signals.wms.inventory",
        "env_keys": [],
    },
    {
        "factor_id": "pos_market_basket",
        "name": "First-Party POS & Market Basket History",
        "availability": "SYNTHETIC_PLUS_POS_WEBHOOKS",
        "primary_providers": [
            "Proprietary 1st-party POS (ingested via Shopify/Petpooja/UrbanPiper webhooks)",
            "Open benchmarks for offline research: UCI Groceries / Kaggle Instacart",
        ],
        "endpoint_pattern": "POST /api/v1/ingest/orders + synthetic 1st-party basket association miner",
        "free_tier": "100% deterministic synthetic 1st-party basket history & Apriori lift rules",
        "fallback_mode": "Context-conditioned POS basket generator (rain/match/heat/aqi/festival/morning/baseline)",
        "kafka_topic": "orders.pos.stream",
        "env_keys": ["SHOPIFY_WEBHOOK_SECRET", "PETPOOJA_WEBHOOK_SECRET", "URBANPIPER_WEBHOOK_SECRET"],
    },
    {
        "factor_id": "app_clickstream",
        "name": "Live App Searches & Clickstream Logs",
        "availability": "SYNTHETIC_PLUS_WEBHOOK_INGEST",
        "primary_providers": [
            "First-party mobile/web app telemetry (Segment / Kafka / custom SDK)",
            "Open benchmarks: RetailRocket / Kaggle eCommerce Behavior",
        ],
        "endpoint_pattern": "POST /api/v1/ingest/clickstream (live app telemetry) or synthetic stream",
        "free_tier": "Deterministic rolling 15m search velocity, zero-result & ATC simulator",
        "kafka_topic": "signals.app.clickstream",
        "env_keys": [],
    },
    {
        "factor_id": "nearby_events_pois",
        "name": "Nearby Local Events, Holidays & Venues/POIs",
        "availability": "LIVE_API_WITH_SYNTHETIC_FALLBACK",
        "primary_providers": [
            "Nager.Date Public Holidays API (India IN, free, no key)",
            "OpenStreetMap Overpass API (nearby stadiums/malls/tech parks, free, no key)",
            "Ticketmaster Discovery API (5,000 req/day free key)",
            "PredictHQ API (retail event impact scoring, trial key)",
        ],
        "endpoint_pattern": (
            "https://date.nager.at/api/v3/PublicHolidays/{year}/IN | "
            "https://overpass-api.de/api/interpreter | "
            "https://app.ticketmaster.com/discovery/v2/events.json"
        ),
        "free_tier": "Nager.Date & OSM Overpass free no-key; Ticketmaster 5k/day free key",
        "fallback_mode": "Curated Indian metro stadiums, tech parks, concerts & festivals",
        "kafka_topic": "events.local.feed",
        "env_keys": ["TICKETMASTER_API_KEY", "PREDICTHQ_API_TOKEN"],
    },
)


# ==============================================================================
# 2. Complete 13-Category x 39-Subcategory Product Range & Variation Catalog
# ==============================================================================

@dataclass(frozen=True)
class SkuDefinition:
    sku_id: str
    name: str
    sku_category: str
    sku_subgroup: str
    variations: tuple[str, ...]
    mrp_inr: float
    margin_pct: float
    perishable: bool
    heat_sensitive: bool
    ad_hook: str


PRODUCT_CATALOG: tuple[SkuDefinition, ...] = (
    # --- 1. Original 6 Categories (18 Subcategories) ---
    # HOT_FOOD_BEVERAGE
    SkuDefinition(
        "SKU-HFB-01",
        "Chai & Filter Coffee Premix Pack",
        "HOT_FOOD_BEVERAGE",
        "CHAI_COFFEE_PREMIX",
        ("Masala Chai (10-sachet)", "Ginger Cardamom (250g)", "Filter Coffee (250g)"),
        185.0, 34.0, False, False,
        "Hot masala chai or filter coffee in 10 mins while it pours outside",
    ),
    SkuDefinition(
        "SKU-HFB-02",
        "Hot Snacks & Ready Meals Platter",
        "HOT_FOOD_BEVERAGE",
        "HOT_SNACKS_READY_MEALS",
        ("Onion Pakora Mix", "Punjabi Samosa (4pc/8pc)", "Steamed Momos"),
        155.0, 38.0, True, False,
        "Rainy-day pakoras, Punjabi samosas & hot momos delivered warm",
    ),
    SkuDefinition(
        "SKU-HFB-03",
        "Instant Soups, Noodles & Khichdi Bowls",
        "HOT_FOOD_BEVERAGE",
        "SOUPS_NOODLES_BOWLS",
        ("Cup Noodles (Masala/Schezwan)", "Tomato Soup", "Khichdi Cup"),
        140.0, 32.0, False, False,
        "Comfort noodle cups, soups & khichdi bowls ready in 3 minutes",
    ),
    # RAINWEAR_UMBRELLA
    SkuDefinition(
        "SKU-RNW-01",
        "Windproof Folding Umbrella",
        "RAINWEAR_UMBRELLA",
        "UMBRELLAS_WINDPROOF",
        ("2-Fold Compact", "3-Fold Auto-Open", "Oversized Golf"),
        499.0, 44.0, False, False,
        "Caught in sudden showers? Windproof umbrella at your door in 12 mins",
    ),
    SkuDefinition(
        "SKU-RNW-02",
        "Raincoats & Commuter Ponchos",
        "RAINWEAR_UMBRELLA",
        "RAINCOATS_PONCHOS",
        ("Commuter Poncho", "Two-Piece Rider Suit (M/L/XL)"),
        449.0, 48.0, False, False,
        "Stay dry through heavy downpours with instant-delivery rain gear",
    ),
    SkuDefinition(
        "SKU-RNW-03",
        "Waterproof Footwear & Commute Gear",
        "RAINWEAR_UMBRELLA",
        "WATERPROOF_FOOTWEAR_GEAR",
        ("Silicone Shoe Covers", "Waterproof Phone Pouch", "Bag Cover"),
        249.0, 46.0, False, False,
        "Protect sneakers, phones & backpacks on waterlogged streets",
    ),
    # COLD_DRINKS_ICE_CREAM
    SkuDefinition(
        "SKU-CDI-01",
        "Artisan Ice Cream Tubs & Bars",
        "COLD_DRINKS_ICE_CREAM",
        "ICE_CREAM_TUBS_BARS",
        ("Belgian Chocolate 750ml", "Mango Tub", "Chocobar 4-Pack"),
        320.0, 36.0, True, True,
        "Beat the afternoon heat with frozen Belgian chocolate & mango tubs",
    ),
    SkuDefinition(
        "SKU-CDI-02",
        "Chilled Hydration & Electrolytes",
        "COLD_DRINKS_ICE_CREAM",
        "HYDRATION_ELECTROLYTES",
        ("Tender Coconut (200ml x 4)", "Lemon ORS", "Glucose D"),
        220.0, 35.0, True, False,
        "Instant chilled coconut water & electrolyte hydration in minutes",
    ),
    SkuDefinition(
        "SKU-CDI-03",
        "Sodas, Mixers & Energy Drinks",
        "COLD_DRINKS_ICE_CREAM",
        "SODAS_MIXERS_ENERGY",
        ("Cola 6-Pack", "Ginger Ale", "Tonic Water", "Energy Drink"),
        290.0, 30.0, False, False,
        "Ice-cold colas, craft mixers & energy cans delivered chilled",
    ),
    # AIR_CARE_HEALTH
    SkuDefinition(
        "SKU-ACH-01",
        "Certified N95 & KN95 Respiratory Masks",
        "AIR_CARE_HEALTH",
        "RESPIRATORY_MASKS",
        ("N95 Adult (5-Pack)", "Kids N95", "KN95 Black"),
        399.0, 45.0, False, False,
        "High AQI alert: certified adult & kids N95 masks delivered fast",
    ),
    SkuDefinition(
        "SKU-ACH-02",
        "HEPA Purifier Replacement Filters",
        "AIR_CARE_HEALTH",
        "PURIFIERS_FILTERS",
        ("HEPA H13 Filter", "Carbon Pre-Filter", "Car Air Purifier"),
        1499.0, 40.0, False, False,
        "Keep home & car air clean when PM2.5 spikes outside",
    ),
    SkuDefinition(
        "SKU-ACH-03",
        "Steam Vaporizer & Throat Relief Kit",
        "AIR_CARE_HEALTH",
        "STEAM_THROAT_RELIEF",
        ("Electric Vaporizer", "Tulsi Lozenges", "Nasal Inhaler"),
        295.0, 43.0, False, False,
        "Soothing steam & herbal throat relief for hazy smog evenings",
    ),
    # SNACKS_PARTY
    SkuDefinition(
        "SKU-SNP-01",
        "Loaded Nachos, Kettle Chips & Dips",
        "SNACKS_PARTY",
        "CHIPS_NACHOS_DIPS",
        ("Loaded Nachos + Salsa", "Kettle Chips (Peri-Peri/Sea Salt)"),
        260.0, 41.0, False, False,
        "First-ball snack delivery: loaded nachos & peri-peri kettle chips",
    ),
    SkuDefinition(
        "SKU-SNP-02",
        "Party Ice 2kg & Cocktail Mixers",
        "SNACKS_PARTY",
        "ICE_PARTY_MIXERS",
        ("Party Ice 2kg", "Cocktail Mixers", "Soda 1.25L"),
        215.0, 47.0, True, True,
        "Hosting match night? Party ice & cocktail mixers at your door in 10 mins",
    ),
    SkuDefinition(
        "SKU-SNP-03",
        "Party Desserts, Brownies & Popcorn",
        "SNACKS_PARTY",
        "DESSERTS_BITE_SWEETS",
        ("Brownie Bites", "Choco Lava Cup", "Party Popcorn"),
        235.0, 42.0, True, False,
        "Sweeten the watch party with warm choco lava cups & brownie bites",
    ),
    # GROCERY_ESSENTIALS
    SkuDefinition(
        "SKU-GRC-01",
        "Daily Dairy, Bread & Eggs Essentials",
        "GROCERY_ESSENTIALS",
        "DAIRY_BREAD_EGGS",
        ("Full Cream Milk (500ml/1L)", "Brown Bread", "6/12 Eggs"),
        215.0, 22.0, True, False,
        "Skip the traffic jam — fresh milk, bread & eggs at your doorstep",
    ),
    SkuDefinition(
        "SKU-GRC-02",
        "Ready-to-Cook Dinner Meal Kits",
        "GROCERY_ESSENTIALS",
        "COOKING_MEAL_KITS",
        ("Paneer Gravy Kit", "Pasta Sauce + Penne", "Dal Tadka Kit"),
        295.0, 31.0, True, False,
        "Stuck in commute gridlock? Dinner kits waiting when you reach home",
    ),
    SkuDefinition(
        "SKU-GRC-03",
        "Fresh Fruits, Cut Salads & Veggies",
        "GROCERY_ESSENTIALS",
        "FRESH_FRUITS_VEGGIES",
        ("Seasonal Fruit Basket", "Cut Salad Box", "Tomato/Onion 1kg"),
        265.0, 28.0, True, False,
        "Handpicked fruits, crisp salads & daily veggies delivered fresh",
    ),

    # --- 2. 7 New High-Margin Categories (21 Subcategories) ---
    # PERSONAL_CARE_GROOMING
    SkuDefinition(
        "SKU-PCG-01",
        "SPF 50 Sun & Heat Protection Kit",
        "PERSONAL_CARE_GROOMING",
        "SUN_HEAT_PROTECTION",
        ("SPF 50 Gel (50g/100g)", "Aloe Vera Gel", "Lip Balm SPF"),
        425.0, 52.0, False, False,
        "UV & heatwave alert: SPF 50 gel & cooling aloe delivered before you step out",
    ),
    SkuDefinition(
        "SKU-PCG-02",
        "Deo, Cooling Wet Wipes & Hygiene",
        "PERSONAL_CARE_GROOMING",
        "DEO_WIPES_HYGIENE",
        ("Wet Wipes (25/50ct)", "Pocket Deodorant", "Face Wash"),
        245.0, 50.0, False, False,
        "Refresh instantly on humid commutes or before evening plans",
    ),
    SkuDefinition(
        "SKU-PCG-03",
        "Quick Grooming & Last-Minute Styling",
        "PERSONAL_CARE_GROOMING",
        "SHAVING_QUICK_GROOM",
        ("Travel Razor Kit", "Dry Shampoo", "Hair Wax"),
        360.0, 54.0, False, False,
        "Heading to a concert or mixer? Instant grooming essentials in 10 mins",
    ),
    # PHARMA_OTC_WELLNESS
    SkuDefinition(
        "SKU-POT-01",
        "Mosquito & Vector Protection Care",
        "PHARMA_OTC_WELLNESS",
        "MOSQUITO_VECTOR_CARE",
        ("Liquid Vaporizer Refill", "Roll-On Repellent", "Electric Racquet"),
        310.0, 48.0, False, False,
        "Monsoon mosquito spike: vaporizer refills & roll-on protection fast",
    ),
    SkuDefinition(
        "SKU-POT-02",
        "Pain, Fever & First-Aid Essentials",
        "PHARMA_OTC_WELLNESS",
        "PAIN_FEVER_FIRST_AID",
        ("Antiseptic Liquid", "Bandage Pack", "Pain Relief Spray"),
        285.0, 46.0, False, False,
        "Home first-aid & rapid pain relief spray delivered to your door",
    ),
    SkuDefinition(
        "SKU-POT-03",
        "Gut, Acidity & Digestive Relief",
        "PHARMA_OTC_WELLNESS",
        "GUT_DIGESTIVE_RELIEF",
        ("Antacid Sachets", "Probiotic Drink", "ORS Powder"),
        195.0, 49.0, False, False,
        "Post-feast or heat relief: antacids, probiotics & ORS in minutes",
    ),
    # ELECTRONICS_ACCESSORIES
    SkuDefinition(
        "SKU-ELC-01",
        "Power Banks & Fast Charging Backup",
        "ELECTRONICS_ACCESSORIES",
        "CHARGING_POWER_BACKUP",
        ("10,000mAh Power Bank", "USB-C Fast Cable", "20W Adapter"),
        1199.0, 42.0, False, False,
        "Monsoon outage or low battery? 10,000mAh power banks & 20W chargers fast",
    ),
    SkuDefinition(
        "SKU-ELC-02",
        "Batteries & Emergency LED Lighting",
        "ELECTRONICS_ACCESSORIES",
        "BATTERIES_LIGHTING",
        ("AA/AAA 4-Pack", "Rechargeable Emergency LED Bulb"),
        380.0, 45.0, False, False,
        "Stay lit through storm power cuts with rechargeable LED bulbs & cells",
    ),
    SkuDefinition(
        "SKU-ELC-03",
        "Audio & Commute Mobile Essentials",
        "ELECTRONICS_ACCESSORIES",
        "AUDIO_MOBILE_ESSENTIALS",
        ("Wired Type-C Earphones", "Car Phone Mount"),
        549.0, 47.0, False, False,
        "Upgrade your commute or WFH calls with Type-C audio & car mounts",
    ),
    # CLEANING_HOUSEHOLD
    SkuDefinition(
        "SKU-CLN-01",
        "Disinfectants & Floor Hygiene Care",
        "CLEANING_HOUSEHOLD",
        "DISINFECTANTS_FLOOR_CARE",
        ("Pine/Citrus Disinfectant (500ml/1L)", "Bathroom Cleaner"),
        270.0, 44.0, False, False,
        "Keep rainy-day floors germ-free with pine & citrus disinfectants",
    ),
    SkuDefinition(
        "SKU-CLN-02",
        "Laundry Pods & Fabric Care",
        "CLEANING_HOUSEHOLD",
        "LAUNDRY_FABRIC_CARE",
        ("Liquid Detergent Pods", "Fabric Conditioner", "Stain Remover"),
        395.0, 43.0, False, False,
        "Fresh indoor-dry laundry during damp weather with pods & conditioners",
    ),
    SkuDefinition(
        "SKU-CLN-03",
        "Trash Utility & Drain Maintenance",
        "CLEANING_HOUSEHOLD",
        "TRASH_PEST_UTILITY",
        ("Biodegradable Garbage Bags (M/L)", "Drain Cleaner"),
        225.0, 46.0, False, False,
        "Post-party cleanup & monsoon drain care delivered in 10 mins",
    ),
    # BABY_PET_CARE
    SkuDefinition(
        "SKU-BPC-01",
        "Baby Diaper Pants & Unscented Wipes",
        "BABY_PET_CARE",
        "DIAPERS_WIPES_BABY",
        ("Diaper Pants (S/M/L/XL)", "Unscented Baby Wipes 72ct"),
        540.0, 38.0, False, False,
        "Running low on diapers? Skip the traffic — instant baby care delivery",
    ),
    SkuDefinition(
        "SKU-BPC-02",
        "Infant Cereal, Purees & Formula",
        "BABY_PET_CARE",
        "BABY_FOOD_FORMULA",
        ("Infant Cereal", "Fruit Puree Pouch", "Stage-1/2 Formula"),
        480.0, 36.0, True, False,
        "Trusted baby cereals, purees & formula delivered right on schedule",
    ),
    SkuDefinition(
        "SKU-BPC-03",
        "Dog & Cat Food and Chew Treats",
        "BABY_PET_CARE",
        "PET_FOOD_TREATS",
        ("Adult Dog Gravy Pouch", "Cat Dry Food 400g", "Chew Sticks"),
        365.0, 44.0, False, False,
        "Rainy evening? Keep tails wagging with instant pet food & treats",
    ),
    # SEASONAL_FESTIVAL_GIFTING
    SkuDefinition(
        "SKU-SFG-01",
        "Pooja & Festival Ritual Kits",
        "SEASONAL_FESTIVAL_GIFTING",
        "POOJA_RITUAL_KITS",
        ("Agarbatti + Camphor", "Ghee Diya Pack", "Pooja Thali"),
        299.0, 52.0, False, False,
        "Festive ready in 10 mins: complete pooja kits, ghee diyas & camphor",
    ),
    SkuDefinition(
        "SKU-SFG-02",
        "Festive Mithai, Truffles & Dry Fruit Boxes",
        "SEASONAL_FESTIVAL_GIFTING",
        "SWEETS_CHOCOLATE_BOXES",
        ("Assorted Mithai 250g", "Truffle Gift Box", "Dry Fruit Pack"),
        599.0, 49.0, True, True,
        "Last-minute gifting solved: assorted mithai, truffles & dry fruit boxes",
    ),
    SkuDefinition(
        "SKU-SFG-03",
        "Gift Wrap, Candles & Party Decor",
        "SEASONAL_FESTIVAL_GIFTING",
        "GREETING_WRAP_PARTY",
        ("Gift Bag + Ribbon", "Birthday Candles", "Balloons"),
        199.0, 58.0, False, False,
        "Instant celebration kit: gift bags, ribbons, candles & balloons",
    ),
    # BREAKFAST_DAIRY_RTE
    SkuDefinition(
        "SKU-BDR-01",
        "Rolled Oats, Protein Muesli & Granola",
        "BREAKFAST_DAIRY_RTE",
        "CEREALS_OATS_GRANOLA",
        ("Rolled Oats 500g", "Protein Muesli", "Choco Granola"),
        345.0, 41.0, False, False,
        "Power your morning rush with high-protein muesli & choco granola",
    ),
    SkuDefinition(
        "SKU-BDR-02",
        "Peanut Butter, Raw Honey & Berry Jams",
        "BREAKFAST_DAIRY_RTE",
        "SPREADS_JAMS_HONEY",
        ("Creamy/Crunchy Peanut Butter", "Raw Honey", "Berry Jam"),
        310.0, 43.0, False, False,
        "Quick nutritious breakfast spreads delivered before your first call",
    ),
    SkuDefinition(
        "SKU-BDR-03",
        "Chilled Cold Brew & 25g Protein Shakes",
        "BREAKFAST_DAIRY_RTE",
        "COLD_BREW_PROTEIN_SHAKES",
        ("Iced Latte Can", "25g Protein Shake (Choc/Vanilla)"),
        240.0, 45.0, True, True,
        "Grab-and-go iced latte cans & 25g protein shakes delivered chilled",
    ),
)

CATALOG_BY_SKU: dict[str, SkuDefinition] = {item.sku_id: item for item in PRODUCT_CATALOG}
CATALOG_BY_CATEGORY: dict[str, list[SkuDefinition]] = {}
CATALOG_BY_SUBGROUP: dict[str, SkuDefinition] = {}
for _sku in PRODUCT_CATALOG:
    CATALOG_BY_CATEGORY.setdefault(_sku.sku_category, []).append(_sku)
    CATALOG_BY_SUBGROUP[_sku.sku_subgroup] = _sku

SKU_CATEGORIES: tuple[str, ...] = (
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
)

SKU_SUBGROUPS: tuple[str, ...] = tuple(item.sku_subgroup for item in PRODUCT_CATALOG)


# ==============================================================================
# 3. Deterministic Seed Helper
# ==============================================================================

def _stable_rng(namespace: str, pin_code: str, dt_utc: datetime) -> random.Random:
    """Create a deterministic RNG seeded by namespace + pin + UTC hour bucket."""
    hour_key = dt_utc.astimezone(UTC).strftime("%Y%m%d%H")
    digest = hashlib.sha256(f"{namespace}:{pin_code}:{hour_key}".encode()).hexdigest()
    return random.Random(int(digest[:16], 16))


# ==============================================================================
# 4. Official Sports Match Schedules (Live Parsers + Curated Fallback)
# ==============================================================================

CITY_SPORTS_VENUES: dict[str, list[dict[str, Any]]] = {
    "BOM": [
        {"venue": "Wankhede Stadium", "pin_code": "400001", "lat": 18.9389, "lon": 72.8258, "team_keywords": ["mumbai", "mi", "india"]},
        {"venue": "Mumbai Football Arena", "pin_code": "400053", "lat": 19.1243, "lon": 72.8351, "team_keywords": ["mumbai city", "mcfc"]},
    ],
    "BLR": [
        {"venue": "M. Chinnaswamy Stadium", "pin_code": "560001", "lat": 12.9788, "lon": 77.5996, "team_keywords": ["bengaluru", "bangalore", "rcb", "india"]},
        {"venue": "Sree Kanteerava Stadium", "pin_code": "560001", "lat": 12.9698, "lon": 77.5936, "team_keywords": ["bengaluru fc", "bfc"]},
    ],
    "DEL": [
        {"venue": "Arun Jaitley Stadium", "pin_code": "110001", "lat": 28.6379, "lon": 77.2432, "team_keywords": ["delhi", "dc", "india"]},
        {"venue": "Jawaharlal Nehru Stadium", "pin_code": "110024", "lat": 28.5828, "lon": 77.2344, "team_keywords": ["delhi", "punjab fc", "india"]},
    ],
}


def _match_city_for_fixture(name: str, venue: str) -> tuple[str, str | None]:
    blob = f"{name} {venue}".lower()
    for city_id, venues in CITY_SPORTS_VENUES.items():
        for v in venues:
            if v["venue"].lower() in blob or any(kw in blob for kw in v["team_keywords"]):
                return city_id, str(v["pin_code"])
    return "ALL", None


def parse_cricketdata_matches(payload: dict[str, Any], now_utc: datetime | None = None) -> list[dict[str, Any]]:
    """Parse CricketData.org `/v1/currentMatches` or `/v1/series_info` JSON into canonical records."""
    ref = now_utc or datetime.now(UTC)
    raw_items = payload.get("data") or []
    if isinstance(raw_items, dict):
        raw_items = raw_items.get("matchList") or []
    matches: list[dict[str, Any]] = []
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        name = str(item.get("name") or "").strip()
        if not name:
            continue
        venue = str(item.get("venue") or "India Venue").strip()
        dt_str = str(item.get("dateTimeGMT") or item.get("date") or "")
        try:
            cleaned = dt_str.replace("Z", "+00:00")
            if len(cleaned) == 10:
                cleaned = f"{cleaned}T14:00:00+00:00"
            starts = datetime.fromisoformat(cleaned)
            if starts.tzinfo is None:
                starts = starts.replace(tzinfo=UTC)
            starts = starts.astimezone(UTC)
        except ValueError:
            starts = ref
        ends = starts + timedelta(hours=4)
        city_id, venue_pin = _match_city_for_fixture(name, venue)
        match_type = str(item.get("matchType") or "t20").upper()
        is_high_profile = any(tok in name.lower() for tok in ("ipl", "india", "rcb", "mi", "csk", "dc", "final"))
        matches.append(
            {
                "match_id": f"cricapi-{item.get('id') or abs(hash(name))}",
                "sport": "CRICKET",
                "league": "IPL / International Cricket" if is_high_profile else f"Cricket ({match_type})",
                "match_name": name,
                "venue": venue,
                "city_id": city_id,
                "venue_pin_code": venue_pin,
                "starts_at_utc": starts.isoformat(),
                "ends_at_utc": ends.isoformat(),
                "impact_score": 0.90 if is_high_profile else 0.65,
                "target_categories": [
                    "SNACKS_PARTY",
                    "COLD_DRINKS_ICE_CREAM",
                    "HOT_FOOD_BEVERAGE",
                    "PHARMA_OTC_WELLNESS",
                    "CLEANING_HOUSEHOLD",
                ],
                "source": "live_api:cricketdata",
            }
        )
    return matches


def parse_thesportsdb_events(payload: dict[str, Any], now_utc: datetime | None = None) -> list[dict[str, Any]]:
    """Parse TheSportsDB `/eventsday.php` JSON into canonical sports match records."""
    ref = now_utc or datetime.now(UTC)
    raw_events = payload.get("events") or []
    matches: list[dict[str, Any]] = []
    for item in raw_events:
        if not isinstance(item, dict):
            continue
        sport = str(item.get("strSport") or "").upper()
        if sport not in ("CRICKET", "SOCCER", "FOOTBALL"):
            continue
        name = str(item.get("strEvent") or "").strip()
        if not name:
            continue
        venue = str(item.get("strVenue") or "Stadium").strip()
        ts_raw = item.get("strTimestamp") or f"{item.get('dateEvent', ref.date().isoformat())}T{item.get('strTime', '14:00:00')}"
        try:
            cleaned = str(ts_raw).replace("Z", "+00:00")
            starts = datetime.fromisoformat(cleaned)
            if starts.tzinfo is None:
                starts = starts.replace(tzinfo=UTC)
            starts = starts.astimezone(UTC)
        except ValueError:
            starts = ref
        ends = starts + timedelta(hours=3)
        city_id, venue_pin = _match_city_for_fixture(name, venue)
        league = str(item.get("strLeague") or sport)
        impact = 0.88 if any(k in league.lower() for k in ("ipl", "indian", "premier", "champions", "world")) else 0.62
        matches.append(
            {
                "match_id": f"tsdb-{item.get('idEvent') or abs(hash(name))}",
                "sport": "FOOTBALL" if sport == "SOCCER" else sport,
                "league": league,
                "match_name": name,
                "venue": venue,
                "city_id": city_id,
                "venue_pin_code": venue_pin,
                "starts_at_utc": starts.isoformat(),
                "ends_at_utc": ends.isoformat(),
                "impact_score": impact,
                "target_categories": [
                    "SNACKS_PARTY",
                    "COLD_DRINKS_ICE_CREAM",
                    "HOT_FOOD_BEVERAGE",
                    "PHARMA_OTC_WELLNESS",
                ],
                "source": "live_api:thesportsdb",
            }
        )
    return matches


def get_curated_sports_matches(
    city_id: str,
    now_utc: datetime | None = None,
) -> list[dict[str, Any]]:
    """Return realistic Indian IPL/Cricket & Football fixtures relative to current UTC day."""
    ref = (now_utc or datetime.now(UTC)).astimezone(UTC)
    day_base = ref.replace(hour=0, minute=0, second=0, microsecond=0)
    fixtures = [
        {
            "match_id": f"curated-ipl-bom-{day_base.strftime('%Y%m%d')}",
            "sport": "CRICKET",
            "league": "IPL T20 Prime Time",
            "match_name": "Mumbai Indians vs Chennai Super Kings (T20)",
            "venue": "Wankhede Stadium, Mumbai",
            "city_id": "BOM",
            "venue_pin_code": "400001",
            "starts_at_utc": (day_base + timedelta(hours=14, minutes=0)).isoformat(),
            "ends_at_utc": (day_base + timedelta(hours=17, minutes=45)).isoformat(),
            "impact_score": 0.92,
            "target_categories": ["SNACKS_PARTY", "COLD_DRINKS_ICE_CREAM", "HOT_FOOD_BEVERAGE", "PHARMA_OTC_WELLNESS"],
            "source": "synthetic_fallback:curated_schedule",
        },
        {
            "match_id": f"curated-ipl-blr-{day_base.strftime('%Y%m%d')}",
            "sport": "CRICKET",
            "league": "IPL T20 Prime Time",
            "match_name": "Royal Challengers Bengaluru vs Kolkata Knight Riders",
            "venue": "M. Chinnaswamy Stadium, Bengaluru",
            "city_id": "BLR",
            "venue_pin_code": "560001",
            "starts_at_utc": (day_base + timedelta(hours=14, minutes=0)).isoformat(),
            "ends_at_utc": (day_base + timedelta(hours=17, minutes=45)).isoformat(),
            "impact_score": 0.90,
            "target_categories": ["SNACKS_PARTY", "COLD_DRINKS_ICE_CREAM", "HOT_FOOD_BEVERAGE", "PHARMA_OTC_WELLNESS"],
            "source": "synthetic_fallback:curated_schedule",
        },
        {
            "match_id": f"curated-isl-del-{day_base.strftime('%Y%m%d')}",
            "sport": "FOOTBALL",
            "league": "Indian Super League / International Friendly",
            "match_name": "Delhi Capitals / India XI Evening Clash",
            "venue": "Arun Jaitley Stadium, New Delhi",
            "city_id": "DEL",
            "venue_pin_code": "110001",
            "starts_at_utc": (day_base + timedelta(hours=13, minutes=30)).isoformat(),
            "ends_at_utc": (day_base + timedelta(hours=17, minutes=0)).isoformat(),
            "impact_score": 0.84,
            "target_categories": ["SNACKS_PARTY", "COLD_DRINKS_ICE_CREAM", "HOT_FOOD_BEVERAGE", "CLEANING_HOUSEHOLD"],
            "source": "synthetic_fallback:curated_schedule",
        },
    ]
    upper_city = city_id.upper()
    if upper_city == "ALL":
        return fixtures
    return [f for f in fixtures if f["city_id"] in (upper_city, "ALL")]


def compute_sports_signal_for_pin(
    pin_code: str,
    city_id: str,
    matches: list[dict[str, Any]],
    now_utc: datetime,
) -> dict[str, Any]:
    """Compute active/pre-match sports demand intensity for a pin code."""
    ref = now_utc.astimezone(UTC)
    active_matches: list[dict[str, Any]] = []
    peak_intensity = 0.0

    for match in matches:
        m_city = str(match.get("city_id", "ALL")).upper()
        if m_city not in ("ALL", city_id.upper()):
            continue
        starts = datetime.fromisoformat(str(match["starts_at_utc"]).replace("Z", "+00:00")).astimezone(UTC)
        ends = datetime.fromisoformat(str(match["ends_at_utc"]).replace("Z", "+00:00")).astimezone(UTC)
        pre_window_start = starts - timedelta(hours=2)
        if pre_window_start <= ref <= ends:
            phase = "LIVE" if starts <= ref <= ends else "PRE_MATCH_STOCKUP"
            base_impact = float(match.get("impact_score", 0.75))
            venue_bonus = 0.12 if str(match.get("venue_pin_code") or "") == pin_code else 0.0
            phase_mult = 1.0 if phase == "LIVE" else 0.85
            effective = min(1.0, round((base_impact + venue_bonus) * phase_mult, 3))
            peak_intensity = max(peak_intensity, effective)
            active_matches.append({**match, "phase": phase, "effective_intensity": effective})
        elif ends > ref and starts <= ref + timedelta(hours=8):
            effective = round(float(match.get("impact_score", 0.7)) * 0.35, 3)
            peak_intensity = max(peak_intensity, effective)
            active_matches.append({**match, "phase": "UPCOMING_TODAY", "effective_intensity": effective})

    return {
        "pin_code": pin_code,
        "city_id": city_id,
        "sports_intensity": round(peak_intensity, 3),
        "active_matches": active_matches,
        "data_source": (
            active_matches[0]["source"]
            if active_matches
            else "synthetic_fallback:curated_schedule"
        ),
    }


# ==============================================================================
# 5. Real-Time Road Traffic APIs (TomTom v4 / HERE v7 Parsers + Fallback)
# ==============================================================================

def parse_tomtom_flow_response(
    pin_code: str,
    city_id: str,
    payload: dict[str, Any],
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Parse TomTom Traffic Flow Segment Data v4 JSON into canonical congestion telemetry."""
    ref = (now_utc or datetime.now(UTC)).astimezone(UTC)
    seg = payload.get("flowSegmentData") or {}
    current_speed = max(1.0, float(seg.get("currentSpeed", 25.0)))
    free_flow_speed = max(current_speed, float(seg.get("freeFlowSpeed", 40.0)))
    current_tt = max(1.0, float(seg.get("currentTravelTime", 120.0)))
    free_flow_tt = max(1.0, float(seg.get("freeFlowTravelTime", 90.0)))
    road_closure = bool(seg.get("roadClosure", False))

    congestion_index = 1.0 if road_closure else min(1.0, max(0.0, 1.0 - (current_speed / free_flow_speed)))
    travel_time_ratio = round(current_tt / free_flow_tt, 2)
    extra_rider_eta_min = int(round(congestion_index * 22.0)) + (15 if road_closure else 0)

    return {
        "pin_code": pin_code,
        "city_id": city_id,
        "event_ts_utc": ref.isoformat(),
        "current_speed_kmh": round(current_speed, 1),
        "free_flow_speed_kmh": round(free_flow_speed, 1),
        "congestion_index": round(congestion_index, 3),
        "travel_time_ratio": travel_time_ratio,
        "road_closure": road_closure,
        "estimated_rider_delay_min": extra_rider_eta_min,
        "traffic_level": (
            "GRIDLOCK"
            if congestion_index >= 0.72 or road_closure
            else ("HEAVY" if congestion_index >= 0.45 else ("MODERATE" if congestion_index >= 0.25 else "FREE_FLOW"))
        ),
        "data_source": "live_api:tomtom_v4",
    }


def parse_here_flow_response(
    pin_code: str,
    city_id: str,
    payload: dict[str, Any],
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Parse HERE Traffic Flow API v7 JSON into canonical congestion telemetry."""
    ref = (now_utc or datetime.now(UTC)).astimezone(UTC)
    results = payload.get("results") or []
    jam_factors: list[float] = []
    speeds: list[float] = []
    free_flows: list[float] = []
    for item in results:
        cf = item.get("currentFlow") or {}
        if "jamFactor" in cf:
            jam_factors.append(float(cf["jamFactor"]))
        if "speed" in cf:
            speeds.append(float(cf["speed"]) * 3.6)
        if "freeFlow" in cf:
            free_flows.append(float(cf["freeFlow"]) * 3.6)

    avg_jam = sum(jam_factors) / len(jam_factors) if jam_factors else 3.0
    congestion_index = min(1.0, max(0.0, avg_jam / 10.0))
    curr_kmh = sum(speeds) / len(speeds) if speeds else max(8.0, 38.0 * (1.0 - congestion_index))
    free_kmh = sum(free_flows) / len(free_flows) if free_flows else 38.0
    tt_ratio = round(free_kmh / max(5.0, curr_kmh), 2)
    return {
        "pin_code": pin_code,
        "city_id": city_id,
        "event_ts_utc": ref.isoformat(),
        "current_speed_kmh": round(curr_kmh, 1),
        "free_flow_speed_kmh": round(free_kmh, 1),
        "congestion_index": round(congestion_index, 3),
        "travel_time_ratio": tt_ratio,
        "road_closure": avg_jam >= 9.5,
        "estimated_rider_delay_min": int(round(congestion_index * 22.0)),
        "traffic_level": (
            "GRIDLOCK"
            if congestion_index >= 0.72
            else ("HEAVY" if congestion_index >= 0.45 else ("MODERATE" if congestion_index >= 0.25 else "FREE_FLOW"))
        ),
        "data_source": "live_api:here_v7",
    }


def estimate_synthetic_road_traffic(
    pin_code: str,
    city_id: str,
    now_utc: datetime,
    precip_mm: float = 0.0,
) -> dict[str, Any]:
    """Deterministic Indian metro congestion model driven by IST rush hours & rain."""
    ts_ist = now_utc.astimezone(IST)
    ist_hour = ts_ist.hour
    rng = _stable_rng("road_traffic", pin_code, now_utc)

    if 17 <= ist_hour <= 21:
        base_congestion = 0.58
    elif 8 <= ist_hour <= 11:
        base_congestion = 0.48
    elif 12 <= ist_hour <= 16:
        base_congestion = 0.30
    else:
        base_congestion = 0.14

    high_traffic_pins = {"560034", "560037", "560066", "400053", "400013", "122002", "110001"}
    corridor_bias = 0.12 if pin_code in high_traffic_pins else 0.0
    rain_penalty = min(0.35, max(0.0, precip_mm) * 0.022)
    jitter = rng.uniform(-0.06, 0.06)

    congestion = min(0.95, max(0.05, base_congestion + corridor_bias + rain_penalty + jitter))
    free_flow_kmh = 38.0 if city_id != "BOM" else 34.0
    current_speed = max(5.0, free_flow_kmh * (1.0 - 0.82 * congestion))
    tt_ratio = round(free_flow_kmh / current_speed, 2)
    delay_min = int(round(congestion * 20.0))

    return {
        "pin_code": pin_code,
        "city_id": city_id,
        "event_ts_utc": now_utc.astimezone(UTC).isoformat(),
        "current_speed_kmh": round(current_speed, 1),
        "free_flow_speed_kmh": round(free_flow_kmh, 1),
        "congestion_index": round(congestion, 3),
        "travel_time_ratio": tt_ratio,
        "road_closure": congestion >= 0.90,
        "estimated_rider_delay_min": delay_min,
        "traffic_level": (
            "GRIDLOCK"
            if congestion >= 0.72
            else ("HEAVY" if congestion >= 0.45 else ("MODERATE" if congestion >= 0.25 else "FREE_FLOW"))
        ),
        "data_source": "synthetic_fallback:ist_traffic_model",
    }


# ==============================================================================
# 6. Dark-Store WMS Inventory Feed (Synthetic Generator across 39 Subgroups)
# ==============================================================================

def generate_synthetic_wms_inventory(
    pin_code: str,
    city_id: str,
    now_utc: datetime,
    overrides: dict[str, dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Generate realistic dark-store SKU inventory snapshot across all 39 subgroups."""
    rng = _stable_rng("wms_inventory", pin_code, now_utc)
    rows: list[dict[str, Any]] = []
    override_map = overrides or {}

    for sku in PRODUCT_CATALOG:
        if sku.sku_id in override_map:
            custom = override_map[sku.sku_id]
            on_hand = int(custom.get("on_hand_qty", 0))
            reserved = int(custom.get("reserved_qty", 0))
            available = max(0, on_hand - reserved)
            hours_to_expiry = custom.get("hours_to_expiry")
            data_source = str(custom.get("data_source", "ingested_live:wms_webhook"))
        else:
            roll = rng.random()
            if roll < 0.07:
                on_hand = rng.randint(0, 3)
                reserved = on_hand
            elif roll < 0.20:
                on_hand = rng.randint(10, 22)
                reserved = rng.randint(3, 8)
            elif roll > 0.84:
                on_hand = rng.randint(140, 260)
                reserved = rng.randint(5, 20)
            else:
                on_hand = rng.randint(40, 120)
                reserved = rng.randint(4, 18)
            available = max(0, on_hand - reserved)
            hours_to_expiry = (
                rng.choice([8, 12, 18, 36, 72])
                if sku.perishable and available > 35
                else (720 if not sku.perishable else 48)
            )
            data_source = "synthetic:dark_store_wms"

        hourly_burn = max(2.0, rng.uniform(4.0, 14.0))
        days_of_cover = round(available / (hourly_burn * 16.0), 2) if available > 0 else 0.0

        if available <= 0:
            stock_status = "OUT_OF_STOCK"
        elif available < 15 or days_of_cover < 0.35:
            stock_status = "LOW_STOCK"
        elif (sku.perishable and hours_to_expiry is not None and hours_to_expiry <= 18 and available >= 35) or available >= 150:
            stock_status = "OVERSTOCK_NEAR_EXPIRY"
        else:
            stock_status = "HEALTHY"

        rows.append(
            {
                "pin_code": pin_code,
                "city_id": city_id,
                "sku_id": sku.sku_id,
                "sku_name": sku.name,
                "sku_category": sku.sku_category,
                "sku_subgroup": sku.sku_subgroup,
                "variations": list(sku.variations),
                "on_hand_qty": on_hand,
                "reserved_qty": reserved,
                "available_qty": available,
                "days_of_cover": days_of_cover,
                "hours_to_expiry": hours_to_expiry,
                "margin_pct": sku.margin_pct,
                "mrp_inr": sku.mrp_inr,
                "stock_status": stock_status,
                "updated_at_utc": now_utc.astimezone(UTC).isoformat(),
                "data_source": data_source,
            }
        )
    return rows


# ==============================================================================
# 7. First-Party POS & Market Basket History (13-Category Cross-Sell Patterns)
# ==============================================================================

_CONTEXT_BASKET_PATTERNS: dict[str, list[tuple[list[str], float]]] = {
    "RAIN": [
        (["SKU-HFB-01", "SKU-HFB-02"], 0.22),
        (["SKU-HFB-01", "SKU-HFB-03", "SKU-RNW-01"], 0.14),
        (["SKU-RNW-02", "SKU-RNW-03"], 0.14),
        (["SKU-POT-01", "SKU-CLN-01"], 0.16),  # Mosquito care + floor disinfectant
        (["SKU-ELC-01", "SKU-ELC-02"], 0.14),  # Power bank + emergency LED bulb
        (["SKU-CLN-02", "SKU-CLN-03"], 0.10),  # Indoor laundry pods + drain care
        (["SKU-BPC-01", "SKU-BPC-03"], 0.10),  # Rainy-day diapers + pet food stockup
    ],
    "SPORTS_MATCH": [
        (["SKU-SNP-01", "SKU-CDI-03"], 0.24),
        (["SKU-SNP-02", "SKU-SNP-03"], 0.20),
        (["SKU-SNP-01", "SKU-SNP-02", "SKU-CDI-03"], 0.16),
        (["SKU-HFB-02", "SKU-SNP-01"], 0.14),
        (["SKU-POT-03", "SKU-CLN-03"], 0.14),  # Antacids + post-party garbage bags
        (["SKU-SFG-03", "SKU-SNP-03"], 0.12),  # Party decor + brownie bites
    ],
    "HEAT": [
        (["SKU-CDI-01", "SKU-CDI-02"], 0.24),
        (["SKU-PCG-01", "SKU-CDI-02"], 0.22),  # SPF 50 gel + chilled coconut/ORS
        (["SKU-PCG-02", "SKU-PCG-01"], 0.18),  # Wet wipes/deo + sun protection
        (["SKU-BDR-03", "SKU-CDI-01"], 0.18),  # Cold brew/protein shake + ice cream
        (["SKU-POT-03", "SKU-GRC-03"], 0.18),  # ORS/probiotic + fresh fruit basket
    ],
    "AQI": [
        (["SKU-ACH-01", "SKU-ACH-03"], 0.30),
        (["SKU-ACH-02", "SKU-ACH-01"], 0.22),
        (["SKU-ACH-03", "SKU-HFB-01"], 0.18),
        (["SKU-CLN-01", "SKU-ACH-01"], 0.16),  # Indoor hygiene + masks
        (["SKU-POT-02", "SKU-ACH-03"], 0.14),
    ],
    "FESTIVAL": [
        (["SKU-SFG-01", "SKU-SFG-02"], 0.30),  # Pooja ritual kits + mithai/dry fruit boxes
        (["SKU-SFG-02", "SKU-SFG-03"], 0.22),  # Gift box + gift wrap/candles
        (["SKU-PCG-03", "SKU-PCG-02"], 0.18),  # Quick grooming + deo/hygiene
        (["SKU-SNP-01", "SKU-CDI-03"], 0.16),
        (["SKU-CLN-01", "SKU-SFG-01"], 0.14),  # Festive home cleaning + pooja kit
    ],
    "MORNING_RUSH": [
        (["SKU-BDR-01", "SKU-BDR-02"], 0.26),  # Oats/muesli + peanut butter/honey
        (["SKU-BDR-03", "SKU-GRC-01"], 0.24),  # Cold brew/protein shake + milk/eggs
        (["SKU-PCG-02", "SKU-PCG-03"], 0.18),  # Face wash/deo + quick groom
        (["SKU-BPC-01", "SKU-BPC-02"], 0.16),  # Diapers + baby cereal
        (["SKU-ELC-01", "SKU-ELC-03"], 0.16),  # Fast cable/power bank + commute audio
    ],
    "BASELINE": [
        (["SKU-GRC-01", "SKU-GRC-03"], 0.20),
        (["SKU-GRC-02", "SKU-GRC-01"], 0.16),
        (["SKU-BDR-01", "SKU-BDR-02"], 0.16),
        (["SKU-BPC-01", "SKU-BPC-02"], 0.12),
        (["SKU-CLN-01", "SKU-CLN-02"], 0.12),
        (["SKU-HFB-01", "SKU-SNP-01"], 0.12),
        (["SKU-PCG-02", "SKU-POT-02"], 0.12),
    ],
}


def generate_synthetic_pos_baskets(
    pin_code: str,
    now_utc: datetime,
    *,
    num_baskets: int = 260,
    context_tag: str = "BASELINE",
) -> list[dict[str, Any]]:
    """Synthesize historical 1st-party POS multi-item baskets for association mining."""
    rng = _stable_rng(f"pos_baskets:{context_tag}", pin_code, now_utc)
    patterns = _CONTEXT_BASKET_PATTERNS.get(context_tag.upper(), _CONTEXT_BASKET_PATTERNS["BASELINE"])
    baseline_patterns = _CONTEXT_BASKET_PATTERNS["BASELINE"]
    all_sku_ids = [s.sku_id for s in PRODUCT_CATALOG]

    baskets: list[dict[str, Any]] = []
    for idx in range(num_baskets):
        pool = patterns if rng.random() < 0.72 else baseline_patterns
        r = rng.random()
        acc = 0.0
        chosen = pool[-1][0]
        for items, prob in pool:
            acc += prob
            if r <= acc:
                chosen = list(items)
                break
        if rng.random() < 0.20:
            addon = rng.choice(all_sku_ids)
            if addon not in chosen:
                chosen.append(addon)

        basket_value = sum(CATALOG_BY_SKU[sid].mrp_inr for sid in chosen)
        baskets.append(
            {
                "basket_id": f"bsk-{pin_code}-{idx:04d}",
                "pin_code": pin_code,
                "context_tag": context_tag.upper(),
                "sku_ids": chosen,
                "basket_value_inr": round(basket_value, 2),
                "data_source": "synthetic:first_party_pos_history",
            }
        )
    return baskets


def mine_market_basket_rules(
    baskets: list[dict[str, Any]],
    *,
    min_support: float = 0.03,
    min_confidence: float = 0.28,
    top_k: int = 18,
) -> list[dict[str, Any]]:
    """Compute Apriori 2-itemset association rules (support, confidence, lift)."""
    total = len(baskets)
    if total == 0:
        return []

    item_counts: Counter[str] = Counter()
    pair_counts: Counter[tuple[str, str]] = Counter()

    for basket in baskets:
        unique_items = sorted(set(basket.get("sku_ids") or []))
        for item in unique_items:
            item_counts[item] += 1
        for i in range(len(unique_items)):
            for j in range(i + 1, len(unique_items)):
                pair_counts[(unique_items[i], unique_items[j])] += 1

    rules: list[dict[str, Any]] = []
    for (sku_a, sku_b), pair_cnt in pair_counts.items():
        support = pair_cnt / total
        if support < min_support:
            continue
        for ant, cons in ((sku_a, sku_b), (sku_b, sku_a)):
            conf = pair_cnt / max(1, item_counts[ant])
            cons_support = item_counts[cons] / total
            lift = conf / max(1e-6, cons_support)
            if conf >= min_confidence and lift > 1.05:
                ant_def = CATALOG_BY_SKU.get(ant)
                cons_def = CATALOG_BY_SKU.get(cons)
                rules.append(
                    {
                        "antecedent_sku": ant,
                        "antecedent_name": ant_def.name if ant_def else ant,
                        "antecedent_category": ant_def.sku_category if ant_def else "GROCERY_ESSENTIALS",
                        "antecedent_subgroup": ant_def.sku_subgroup if ant_def else "DAIRY_BREAD_EGGS",
                        "consequent_sku": cons,
                        "consequent_name": cons_def.name if cons_def else cons,
                        "consequent_category": cons_def.sku_category if cons_def else "GROCERY_ESSENTIALS",
                        "consequent_subgroup": cons_def.sku_subgroup if cons_def else "DAIRY_BREAD_EGGS",
                        "support": round(support, 3),
                        "confidence": round(conf, 3),
                        "lift": round(lift, 2),
                        "bundle_mrp_inr": round((ant_def.mrp_inr if ant_def else 0.0) + (cons_def.mrp_inr if cons_def else 0.0), 2),
                    }
                )

    rules.sort(key=lambda r: (-r["lift"], -r["confidence"], -r["support"]))
    return rules[:top_k]


# ==============================================================================
# 8. Live App Searches & Clickstream Logs (13 Categories)
# ==============================================================================

_CATEGORY_SEARCH_QUERIES: dict[str, list[str]] = {
    "HOT_FOOD_BEVERAGE": ["masala chai premix", "punjabi samosa 8pc", "schezwan cup noodles", "filter coffee 250g"],
    "RAINWEAR_UMBRELLA": ["3-fold auto umbrella", "rider rain suit xl", "silicone shoe covers", "waterproof phone pouch"],
    "COLD_DRINKS_ICE_CREAM": ["belgian chocolate 750ml", "tender coconut 4 pack", "lemon ors", "ginger ale tonic"],
    "AIR_CARE_HEALTH": ["n95 adult 5 pack", "hepa h13 filter", "electric steam vaporizer", "kids n95 mask"],
    "SNACKS_PARTY": ["loaded nachos salsa", "party ice 2kg", "peri peri kettle chips", "choco lava cup"],
    "GROCERY_ESSENTIALS": ["full cream milk 1l", "paneer gravy kit", "cut salad box", "brown bread 12 eggs"],
    "PERSONAL_CARE_GROOMING": ["spf 50 gel 100g", "cooling wet wipes 50ct", "dry shampoo", "aloe vera gel"],
    "PHARMA_OTC_WELLNESS": ["mosquito liquid refill", "pain relief spray", "antacid sachets", "roll on repellent"],
    "ELECTRONICS_ACCESSORIES": ["10000mah power bank", "rechargeable led bulb", "usb-c fast cable 20w", "car phone mount"],
    "CLEANING_HOUSEHOLD": ["pine disinfectant 1l", "liquid detergent pods", "biodegradable garbage bags", "drain cleaner"],
    "BABY_PET_CARE": ["diaper pants xl", "unscented baby wipes 72ct", "adult dog gravy pouch", "cat dry food 400g"],
    "SEASONAL_FESTIVAL_GIFTING": ["assorted mithai 250g", "ghee diya pack", "truffle gift box", "gift bag ribbon"],
    "BREAKFAST_DAIRY_RTE": ["25g protein shake", "rolled oats 500g", "crunchy peanut butter", "iced latte can"],
}


def generate_synthetic_clickstream_signals(
    pin_code: str,
    city_id: str,
    now_utc: datetime,
    *,
    precip_mm: float = 0.0,
    apparent_temp_c: float = 28.0,
    us_aqi: float = 75.0,
    sports_intensity: float = 0.0,
    congestion_index: float = 0.25,
    nearby_intensity: float = 0.0,
    holiday_active: bool = False,
    override: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Generate or normalize rolling 15-min mobile app search & clickstream telemetry across 13 categories."""
    if override is not None:
        return {
            "pin_code": pin_code,
            "city_id": city_id,
            "window_minutes": int(override.get("window_minutes", 15)),
            "event_ts_utc": str(override.get("event_ts_utc") or now_utc.astimezone(UTC).isoformat()),
            "category_search_lift": dict(override.get("category_search_lift") or {}),
            "category_atc_rate": dict(override.get("category_atc_rate") or {}),
            "trending_queries": list(override.get("trending_queries") or []),
            "zero_result_queries": list(override.get("zero_result_queries") or []),
            "total_searches_15m": int(override.get("total_searches_15m", 0)),
            "data_source": "ingested_live:app_clickstream",
        }

    rng = _stable_rng("clickstream", pin_code, now_utc)
    ist_hour = now_utc.astimezone(IST).hour
    is_morning = 6 <= ist_hour <= 10
    lift_by_cat: dict[str, float] = {}
    atc_by_cat: dict[str, float] = {}

    for cat in SKU_CATEGORIES:
        base_lift = rng.uniform(0.90, 1.12)
        if cat == "HOT_FOOD_BEVERAGE":
            base_lift += min(1.8, precip_mm * 0.09) + congestion_index * 0.45 + sports_intensity * 0.35
        elif cat == "RAINWEAR_UMBRELLA":
            base_lift += min(2.4, precip_mm * 0.14)
        elif cat == "COLD_DRINKS_ICE_CREAM":
            base_lift += max(0.0, (apparent_temp_c - 32.0) * 0.14) + sports_intensity * 0.55
        elif cat == "AIR_CARE_HEALTH":
            base_lift += max(0.0, (us_aqi - 150.0) / 140.0)
        elif cat == "SNACKS_PARTY":
            base_lift += sports_intensity * 1.45 + (0.25 if precip_mm >= 5.0 else 0.0) + nearby_intensity * 0.35
        elif cat == "GROCERY_ESSENTIALS":
            base_lift += congestion_index * 0.65 + (0.30 if is_morning else 0.0)
        elif cat == "PERSONAL_CARE_GROOMING":
            base_lift += max(0.0, (apparent_temp_c - 32.0) * 0.13) + nearby_intensity * 0.55
        elif cat == "PHARMA_OTC_WELLNESS":
            base_lift += min(1.2, precip_mm * 0.07) + max(0.0, (us_aqi - 180.0) / 220.0) + sports_intensity * 0.25
        elif cat == "ELECTRONICS_ACCESSORIES":
            base_lift += min(1.3, precip_mm * 0.08) + congestion_index * 0.45
        elif cat == "CLEANING_HOUSEHOLD":
            base_lift += min(1.0, precip_mm * 0.06) + sports_intensity * 0.30 + (0.35 if holiday_active else 0.0)
        elif cat == "BABY_PET_CARE":
            base_lift += congestion_index * 0.75 + min(0.8, precip_mm * 0.05)
        elif cat == "SEASONAL_FESTIVAL_GIFTING":
            base_lift += (1.65 if holiday_active else 0.0) + nearby_intensity * 0.60
        elif cat == "BREAKFAST_DAIRY_RTE":
            base_lift += (1.25 if is_morning else 0.0) + max(0.0, (apparent_temp_c - 33.0) * 0.08) + congestion_index * 0.30

        lift_by_cat[cat] = round(base_lift, 2)
        atc_by_cat[cat] = round(min(0.45, 0.11 + (base_lift - 1.0) * 0.08 + rng.uniform(0.0, 0.04)), 3)

    ranked_cats = sorted(lift_by_cat.items(), key=lambda item: item[1], reverse=True)
    trending_queries: list[dict[str, Any]] = []
    for cat, lift_val in ranked_cats[:5]:
        q_list = _CATEGORY_SEARCH_QUERIES[cat]
        query = q_list[int(rng.random() * len(q_list))]
        searches = int(round(45 * lift_val + rng.randint(10, 40)))
        trending_queries.append(
            {
                "query": query,
                "sku_category": cat,
                "searches_15m": searches,
                "search_lift_x": lift_val,
                "add_to_cart_rate": atc_by_cat[cat],
            }
        )

    zero_results = []
    if precip_mm >= 10.0:
        zero_results.append({"query": "kids transparent raincoat", "searches_15m": rng.randint(12, 34)})
        zero_results.append({"query": "inverter backup mini ups", "searches_15m": rng.randint(10, 28)})
    if sports_intensity >= 0.6:
        zero_results.append({"query": "ipl jersey party pack", "searches_15m": rng.randint(15, 42)})
    if us_aqi >= 200.0:
        zero_results.append({"query": "portable car hepa purifier", "searches_15m": rng.randint(8, 22)})
    if apparent_temp_c >= 35.0:
        zero_results.append({"query": "cooling uv arm sleeves", "searches_15m": rng.randint(9, 25)})

    total_searches = sum(int(round(40 * v)) for v in lift_by_cat.values())
    return {
        "pin_code": pin_code,
        "city_id": city_id,
        "window_minutes": 15,
        "event_ts_utc": now_utc.astimezone(UTC).isoformat(),
        "category_search_lift": lift_by_cat,
        "category_atc_rate": atc_by_cat,
        "trending_queries": trending_queries,
        "zero_result_queries": zero_results,
        "total_searches_15m": total_searches,
        "data_source": "synthetic:app_clickstream",
    }


# ==============================================================================
# 9. Nearby Local Events, Holidays & POIs (Live Parsers + Curated Fallback)
# ==============================================================================

CURATED_NEARBY_POIS: dict[str, list[dict[str, Any]]] = {
    "BLR": [
        {"poi_name": "Koramangala 80ft Road Pub & Music Strip", "poi_type": "NIGHTLIFE_CONCERT", "pin_code": "560034", "lat": 12.9342, "lon": 77.6245, "crowd_index": 0.72, "target_categories": ["SNACKS_PARTY", "COLD_DRINKS_ICE_CREAM", "PERSONAL_CARE_GROOMING"]},
        {"poi_name": "ITPL / Whitefield Tech Park Cluster", "poi_type": "TECH_PARK", "pin_code": "560066", "lat": 12.9855, "lon": 77.7364, "crowd_index": 0.68, "target_categories": ["HOT_FOOD_BEVERAGE", "BREAKFAST_DAIRY_RTE", "ELECTRONICS_ACCESSORIES"]},
        {"poi_name": "M. Chinnaswamy Stadium Precinct", "poi_type": "STADIUM", "pin_code": "560001", "lat": 12.9788, "lon": 77.5996, "crowd_index": 0.85, "target_categories": ["SNACKS_PARTY", "COLD_DRINKS_ICE_CREAM", "PERSONAL_CARE_GROOMING"]},
        {"poi_name": "Indiranagar 100ft Road Cultural Hub", "poi_type": "MALL_CULTURAL", "pin_code": "560038", "lat": 12.9784, "lon": 77.6408, "crowd_index": 0.66, "target_categories": ["SNACKS_PARTY", "SEASONAL_FESTIVAL_GIFTING", "PERSONAL_CARE_GROOMING"]},
    ],
    "BOM": [
        {"poi_name": "Andheri West Infinity Mall & Studio Zone", "poi_type": "MALL_ENTERTAINMENT", "pin_code": "400053", "lat": 19.1411, "lon": 72.8309, "crowd_index": 0.74, "target_categories": ["HOT_FOOD_BEVERAGE", "SNACKS_PARTY", "PERSONAL_CARE_GROOMING"]},
        {"poi_name": "Bandra Bandstand & Carter Road Promenade", "poi_type": "CONCERT_FESTIVAL", "pin_code": "400050", "lat": 19.0544, "lon": 72.8211, "crowd_index": 0.78, "target_categories": ["COLD_DRINKS_ICE_CREAM", "SNACKS_PARTY", "SEASONAL_FESTIVAL_GIFTING"]},
        {"poi_name": "Lower Parel Phoenix Palladium & Corporate Hub", "poi_type": "MALL_CORPORATE", "pin_code": "400013", "lat": 18.9949, "lon": 72.8245, "crowd_index": 0.76, "target_categories": ["BREAKFAST_DAIRY_RTE", "ELECTRONICS_ACCESSORIES", "SEASONAL_FESTIVAL_GIFTING"]},
        {"poi_name": "Wankhede Stadium & Marine Drive", "poi_type": "STADIUM", "pin_code": "400001", "lat": 18.9389, "lon": 72.8258, "crowd_index": 0.88, "target_categories": ["SNACKS_PARTY", "COLD_DRINKS_ICE_CREAM", "PHARMA_OTC_WELLNESS"]},
    ],
    "DEL": [
        {"poi_name": "DLF CyberHub Amphitheatre & Tech Towers", "poi_type": "TECH_PARK_CONCERT", "pin_code": "122002", "lat": 28.4950, "lon": 77.0895, "crowd_index": 0.80, "target_categories": ["SNACKS_PARTY", "BREAKFAST_DAIRY_RTE", "ELECTRONICS_ACCESSORIES", "PERSONAL_CARE_GROOMING"]},
        {"poi_name": "Hauz Khas Village & IIT Delhi Campus", "poi_type": "CAMPUS_NIGHTLIFE", "pin_code": "110016", "lat": 28.5535, "lon": 77.1945, "crowd_index": 0.72, "target_categories": ["SNACKS_PARTY", "HOT_FOOD_BEVERAGE", "PERSONAL_CARE_GROOMING"]},
        {"poi_name": "Connaught Place & Arun Jaitley Stadium", "poi_type": "STADIUM_COMMERCIAL", "pin_code": "110001", "lat": 28.6328, "lon": 77.2197, "crowd_index": 0.82, "target_categories": ["SNACKS_PARTY", "COLD_DRINKS_ICE_CREAM", "SEASONAL_FESTIVAL_GIFTING"]},
        {"poi_name": "Select Citywalk Mall Saket / Malviya Nagar", "poi_type": "MALL", "pin_code": "110017", "lat": 28.5286, "lon": 77.2190, "crowd_index": 0.70, "target_categories": ["SEASONAL_FESTIVAL_GIFTING", "PERSONAL_CARE_GROOMING", "BABY_PET_CARE"]},
    ],
}


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2.0 * r * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))


def parse_ticketmaster_events(payload: dict[str, Any], city_id: str) -> list[dict[str, Any]]:
    """Parse Ticketmaster Discovery v2 JSON into canonical nearby event items."""
    embedded = payload.get("_embedded") or {}
    raw_events = embedded.get("events") or []
    results: list[dict[str, Any]] = []
    for evt in raw_events:
        name = str(evt.get("name") or "").strip()
        if not name:
            continue
        venues = (evt.get("_embedded") or {}).get("venues") or [{}]
        venue = venues[0] if venues else {}
        loc = venue.get("location") or {}
        lat = float(loc.get("latitude", 0.0) or 0.0)
        lon = float(loc.get("longitude", 0.0) or 0.0)
        classifications = evt.get("classifications") or [{}]
        seg = str(((classifications[0] or {}).get("segment") or {}).get("name") or "EVENT").upper()
        results.append(
            {
                "poi_name": name,
                "poi_type": seg,
                "city_id": city_id,
                "lat": lat,
                "lon": lon,
                "crowd_index": 0.78 if seg in ("MUSIC", "SPORTS") else 0.62,
                "target_categories": ["SNACKS_PARTY", "COLD_DRINKS_ICE_CREAM", "PERSONAL_CARE_GROOMING", "SEASONAL_FESTIVAL_GIFTING"],
                "source": "live_api:ticketmaster",
            }
        )
    return results


def parse_nager_holidays(payload: list[dict[str, Any]], now_utc: datetime) -> list[dict[str, Any]]:
    """Parse Nager.Date `/api/v3/PublicHolidays/{year}/IN` response for nearby holiday windows."""
    ref_date = now_utc.astimezone(IST).date()
    active: list[dict[str, Any]] = []
    for row in payload:
        date_str = str(row.get("date") or "")
        try:
            h_date = datetime.strptime(date_str, "%Y-%m-%d").date()
        except ValueError:
            continue
        delta_days = (h_date - ref_date).days
        if -1 <= delta_days <= 3:
            active.append(
                {
                    "holiday_name": str(row.get("name") or row.get("localName") or "India Public Holiday"),
                    "date": date_str,
                    "days_away": delta_days,
                    "impact_score": 0.85 if delta_days == 0 else 0.65,
                    "source": "live_api:nager_date",
                }
            )
    return active


def parse_overpass_pois(payload: dict[str, Any], city_id: str) -> list[dict[str, Any]]:
    """Parse OpenStreetMap Overpass JSON elements into nearby venue/POI records."""
    elements = payload.get("elements") or []
    pois: list[dict[str, Any]] = []
    for el in elements[:25]:
        tags = el.get("tags") or {}
        name = str(tags.get("name") or "").strip()
        if not name:
            continue
        lat = el.get("lat") or (el.get("center") or {}).get("lat")
        lon = el.get("lon") or (el.get("center") or {}).get("lon")
        if lat is None or lon is None:
            continue
        if tags.get("leisure") == "stadium":
            poi_type, crowd, cats = "STADIUM", 0.85, ["SNACKS_PARTY", "COLD_DRINKS_ICE_CREAM", "PERSONAL_CARE_GROOMING"]
        elif tags.get("shop") == "mall" or tags.get("amenity") == "marketplace":
            poi_type, crowd, cats = "MALL", 0.72, ["SEASONAL_FESTIVAL_GIFTING", "PERSONAL_CARE_GROOMING", "SNACKS_PARTY"]
        else:
            poi_type, crowd, cats = "OFFICE_TECH_PARK", 0.65, ["BREAKFAST_DAIRY_RTE", "ELECTRONICS_ACCESSORIES", "HOT_FOOD_BEVERAGE"]
        pois.append(
            {
                "poi_name": name,
                "poi_type": poi_type,
                "city_id": city_id,
                "lat": float(lat),
                "lon": float(lon),
                "crowd_index": crowd,
                "target_categories": cats,
                "source": "live_api:osm_overpass",
            }
        )
    return pois


def get_nearby_pois_and_events(
    pin_code: str,
    city_id: str,
    now_utc: datetime,
    *,
    live_pois: list[dict[str, Any]] | None = None,
    live_holidays: list[dict[str, Any]] | None = None,
    radius_km: float = 5.0,
) -> dict[str, Any]:
    """Resolve nearby high-footfall venues, concerts & India holiday proximity for a pin."""
    pins_by_code = load_pincodes_by_code()
    pin_meta = pins_by_code.get(pin_code) or {"lat": 19.076, "lon": 72.8777}
    p_lat, p_lon = float(pin_meta["lat"]), float(pin_meta["lon"])

    candidates = live_pois if live_pois else CURATED_NEARBY_POIS.get(city_id.upper(), [])
    nearby: list[dict[str, Any]] = []
    for item in candidates:
        dist = _haversine_km(p_lat, p_lon, float(item["lat"]), float(item["lon"]))
        if dist <= radius_km or str(item.get("pin_code") or "") == pin_code:
            prox_weight = max(0.35, 1.0 - (dist / max(radius_km, 1.0)) * 0.65)
            nearby.append(
                {
                    "poi_name": item["poi_name"],
                    "poi_type": item["poi_type"],
                    "distance_km": round(dist, 2),
                    "crowd_index": round(float(item.get("crowd_index", 0.6)) * prox_weight, 3),
                    "target_categories": list(item.get("target_categories") or ["SNACKS_PARTY"]),
                    "source": str(item.get("source") or "synthetic_fallback:curated_metro_pois"),
                }
            )
    nearby.sort(key=lambda x: (-x["crowd_index"], x["distance_km"]))

    holidays = live_holidays or []
    peak_crowd = max((p["crowd_index"] for p in nearby), default=0.0)
    peak_holiday = max((float(h.get("impact_score", 0.0)) for h in holidays), default=0.0)

    return {
        "pin_code": pin_code,
        "city_id": city_id,
        "radius_km": radius_km,
        "nearby_intensity": round(max(peak_crowd, peak_holiday), 3),
        "nearby_pois": nearby[:5],
        "active_holidays": holidays,
        "data_source": (
            nearby[0]["source"]
            if nearby
            else ("live_api:nager_date" if holidays else "synthetic_fallback:curated_metro_pois")
        ),
    }


# ==============================================================================
# 10. Unified Multi-Factor Product Range & Subcategory Assortment Engine
# ==============================================================================

@dataclass(frozen=True)
class ProductRangeRecommendation:
    sku_category: str
    composite_score: float
    avg_margin_pct: float
    marketing_action: str
    wms_gate_status: str
    available_units: int
    near_expiry_units: int
    factor_breakdown: dict[str, float]
    top_subgroups: list[dict[str, Any]]
    hero_skus: list[dict[str, Any]]
    recommended_bundles: list[dict[str, Any]]
    trending_queries: list[str]
    suggested_ad_headline: str
    real_signal_score: float = 0.0
    expected_demand_lift_pct: float = 0.0
    recommended_budget_multiplier: float = 1.0
    recommended_stock_buffer_pct: int = 0


def score_product_ranges_for_pin(
    *,
    pin_code: str,
    city_id: str,
    now_utc: datetime,
    precip_mm: float = 0.0,
    apparent_temp_c: float = 28.0,
    us_aqi: float = 75.0,
    sports_signal: dict[str, Any] | None = None,
    traffic_signal: dict[str, Any] | None = None,
    wms_inventory: list[dict[str, Any]] | None = None,
    basket_rules: list[dict[str, Any]] | None = None,
    clickstream_signal: dict[str, Any] | None = None,
    nearby_signal: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Fuse all 7 real + synthetic signals to rank all 13 product ranges & 39 subcategories."""
    ref = now_utc.astimezone(UTC)
    ist_hour = ref.astimezone(IST).hour
    is_morning = 6 <= ist_hour <= 10

    sports = sports_signal or compute_sports_signal_for_pin(
        pin_code, city_id, get_curated_sports_matches(city_id, ref), ref
    )
    traffic = traffic_signal or estimate_synthetic_road_traffic(pin_code, city_id, ref, precip_mm=precip_mm)
    wms = wms_inventory if wms_inventory is not None else generate_synthetic_wms_inventory(pin_code, city_id, ref)
    nearby = nearby_signal or get_nearby_pois_and_events(pin_code, city_id, ref)

    sports_int = float(sports.get("sports_intensity", 0.0))
    congestion = float(traffic.get("congestion_index", 0.25))
    nearby_int = float(nearby.get("nearby_intensity", 0.0))
    holiday_active = bool(nearby.get("active_holidays"))

    if basket_rules is None:
        if holiday_active:
            ctx = "FESTIVAL"
        elif precip_mm >= 5.0:
            ctx = "RAIN"
        elif sports_int >= 0.55:
            ctx = "SPORTS_MATCH"
        elif apparent_temp_c >= 35.0:
            ctx = "HEAT"
        elif us_aqi >= 180.0:
            ctx = "AQI"
        elif is_morning:
            ctx = "MORNING_RUSH"
        else:
            ctx = "BASELINE"
        baskets = generate_synthetic_pos_baskets(pin_code, ref, context_tag=ctx)
        rules = mine_market_basket_rules(baskets)
    else:
        rules = basket_rules

    clickstream = clickstream_signal or generate_synthetic_clickstream_signals(
        pin_code,
        city_id,
        ref,
        precip_mm=precip_mm,
        apparent_temp_c=apparent_temp_c,
        us_aqi=us_aqi,
        sports_intensity=sports_int,
        congestion_index=congestion,
        nearby_intensity=nearby_int,
        holiday_active=holiday_active,
    )

    wms_by_cat: dict[str, list[dict[str, Any]]] = {cat: [] for cat in SKU_CATEGORIES}
    for row in wms:
        cat = str(row.get("sku_category", "GROCERY_ESSENTIALS"))
        if cat in wms_by_cat:
            wms_by_cat[cat].append(row)

    search_lifts = clickstream.get("category_search_lift") or {}
    atc_rates = clickstream.get("category_atc_rate") or {}

    recommendations: list[ProductRangeRecommendation] = []
    for cat in SKU_CATEGORIES:
        # 1. Weather, AQI & Time-of-Day Context factor (0..32)
        if cat == "HOT_FOOD_BEVERAGE":
            weather_pts = min(30.0, precip_mm * 1.8) + (5.0 if apparent_temp_c <= 22.0 else 0.0)
        elif cat == "RAINWEAR_UMBRELLA":
            weather_pts = min(32.0, precip_mm * 2.2)
        elif cat == "COLD_DRINKS_ICE_CREAM":
            weather_pts = min(30.0, max(0.0, apparent_temp_c - 31.0) * 3.2)
        elif cat == "AIR_CARE_HEALTH":
            weather_pts = min(32.0, max(0.0, us_aqi - 140.0) * 0.16)
        elif cat == "SNACKS_PARTY":
            weather_pts = 8.0 if precip_mm >= 5.0 else 4.0
        elif cat == "GROCERY_ESSENTIALS":
            weather_pts = 10.0 + min(8.0, precip_mm * 0.4) + (4.0 if is_morning else 0.0)
        elif cat == "PERSONAL_CARE_GROOMING":
            weather_pts = min(28.0, max(0.0, apparent_temp_c - 31.0) * 2.8) + 4.0
        elif cat == "PHARMA_OTC_WELLNESS":
            weather_pts = (
                min(22.0, precip_mm * 1.35)
                + min(12.0, max(0.0, us_aqi - 160.0) * 0.09)
                + min(10.0, max(0.0, apparent_temp_c - 34.0) * 1.6)
            )
            weather_pts = min(30.0, weather_pts)
        elif cat == "ELECTRONICS_ACCESSORIES":
            # Heavy rain -> power-cut backup lighting & power banks
            weather_pts = min(24.0, precip_mm * 1.45) + 4.0
        elif cat == "CLEANING_HOUSEHOLD":
            weather_pts = min(20.0, precip_mm * 1.15) + min(8.0, max(0.0, us_aqi - 180.0) * 0.06) + 3.0
        elif cat == "BABY_PET_CARE":
            weather_pts = min(16.0, precip_mm * 0.9) + 6.0
        elif cat == "SEASONAL_FESTIVAL_GIFTING":
            weather_pts = 4.0
        else:  # BREAKFAST_DAIRY_RTE
            weather_pts = (22.0 if is_morning else 5.0) + min(10.0, max(0.0, apparent_temp_c - 32.0) * 1.5)

        # 2. Official Sports Match factor (0..22)
        if cat == "SNACKS_PARTY":
            sports_pts = round(sports_int * 22.0, 2)
        elif cat in ("COLD_DRINKS_ICE_CREAM", "HOT_FOOD_BEVERAGE"):
            sports_pts = round(sports_int * 14.0, 2)
        elif cat in ("PHARMA_OTC_WELLNESS", "CLEANING_HOUSEHOLD", "SEASONAL_FESTIVAL_GIFTING"):
            sports_pts = round(sports_int * 7.5, 2)
        else:
            sports_pts = round(sports_int * 2.5, 2)

        # 3. Road Traffic factor (-6..+16)
        if cat in ("GROCERY_ESSENTIALS", "HOT_FOOD_BEVERAGE", "BABY_PET_CARE"):
            traffic_pts = round(congestion * 16.0, 2)
        elif cat in ("ELECTRONICS_ACCESSORIES", "BREAKFAST_DAIRY_RTE"):
            traffic_pts = round(congestion * 12.0, 2)
        elif cat == "SNACKS_PARTY":
            traffic_pts = round(congestion * 9.0, 2)
        elif cat == "COLD_DRINKS_ICE_CREAM" and congestion >= 0.72:
            traffic_pts = -6.0  # Melting risk when rider ETA spikes in gridlock
        else:
            traffic_pts = round(congestion * 6.0, 2)

        # 4. Live App Search & Clickstream Intent factor (0..20)
        s_lift = float(search_lifts.get(cat, 1.0))
        atc = float(atc_rates.get(cat, 0.12))
        clickstream_pts = round(min(20.0, max(0.0, (s_lift - 0.85) * 10.0) + atc * 14.0), 2)

        # 5. First-Party POS Market Basket Affinity factor (0..12)
        cat_rules = [r for r in rules if r["antecedent_category"] == cat or r["consequent_category"] == cat]
        max_lift = max((float(r["lift"]) for r in cat_rules), default=1.0)
        basket_pts = round(min(12.0, max(0.0, (max_lift - 1.0) * 5.5)), 2)

        # 6. Nearby Venues / Events / Holidays factor (0..24 for festival gifting on holidays, 0..14 otherwise)
        nearby_hits = [
            p for p in (nearby.get("nearby_pois") or []) if cat in (p.get("target_categories") or [])
        ]
        poi_score = max((float(p["crowd_index"]) for p in nearby_hits), default=0.0) * 11.0
        holiday_bonus = 0.0
        if holiday_active:
            if cat == "SEASONAL_FESTIVAL_GIFTING":
                holiday_bonus = 22.0
            elif cat in ("SNACKS_PARTY", "PERSONAL_CARE_GROOMING", "CLEANING_HOUSEHOLD"):
                holiday_bonus = 8.0
            elif cat in ("GROCERY_ESSENTIALS", "COLD_DRINKS_ICE_CREAM"):
                holiday_bonus = 5.0
        nearby_pts = round(min(26.0, poi_score + holiday_bonus), 2)

        # 7. WMS Inventory Gate & Margin/Expiry Urgency factor
        cat_skus = wms_by_cat.get(cat, [])
        available_units = sum(int(s["available_qty"]) for s in cat_skus)
        in_stock_skus = [s for s in cat_skus if s["stock_status"] != "OUT_OF_STOCK"]
        overstock_skus = [s for s in cat_skus if s["stock_status"] == "OVERSTOCK_NEAR_EXPIRY"]
        near_expiry_units = sum(int(s["available_qty"]) for s in overstock_skus)
        avg_margin = round(
            sum(float(s["margin_pct"]) for s in cat_skus) / max(1, len(cat_skus)), 1
        )
        # Subtle margin tie-breaker (high-margin categories earn +0..4 pts when in stock)
        margin_bonus = round(max(0.0, (avg_margin - 25.0) * 0.12), 2)

        # Strictly real-external-signal score (0..100): weather/AQI, sports, traffic & real calendar/POIs ONLY.
        # Synthetic clickstream, synthetic POS basket, and synthetic WMS stock/margin NEVER distort this score.
        real_raw = weather_pts + sports_pts + traffic_pts + nearby_pts
        real_signal_score = round(min(100.0, max(0.0, real_raw * 1.45)), 2)
        expected_demand_lift_pct = round(max(0.0, (real_signal_score - 20.0) * 0.65), 1)
        if real_signal_score >= 68.0:
            rec_budget_mult = round(min(2.0, 1.35 + (real_signal_score - 68.0) * 0.015), 2)
            rec_stock_buffer_pct = min(50, int(round(25 + (real_signal_score - 68.0) * 0.6)))
        elif real_signal_score >= 45.0:
            rec_budget_mult = round(1.15 + (real_signal_score - 45.0) * 0.008, 2)
            rec_stock_buffer_pct = int(round(12 + (real_signal_score - 45.0) * 0.5))
        else:
            rec_budget_mult = 1.0
            rec_stock_buffer_pct = 0

        if not in_stock_skus or available_units == 0:
            wms_gate = "SUPPRESSED_OUT_OF_STOCK"
            wms_pts = -100.0
            composite = 0.0
            marketing_action = "SUPPRESS_AD_OOS"
            # Only zero out real_signal_score if a live/explicit WMS feed (not default synthetic) reported OOS
            has_live_wms = any(
                not str(s.get("data_source", "")).startswith("synthetic") for s in cat_skus
            )
            if has_live_wms:
                real_signal_score = 0.0
                expected_demand_lift_pct = 0.0
                rec_budget_mult = 1.0
        else:
            if len(in_stock_skus) < len(cat_skus) and available_units < 30:
                wms_gate = "THROTTLED_LOW_STOCK"
                wms_pts = -12.0
            elif overstock_skus:
                wms_gate = "BOOST_OVERSTOCK_NEAR_EXPIRY"
                wms_pts = round(10.0 + margin_bonus, 2)
            else:
                wms_gate = "HEALTHY_STOCK"
                wms_pts = round(4.0 + margin_bonus, 2)

            raw_score = weather_pts + sports_pts + traffic_pts + clickstream_pts + basket_pts + nearby_pts + wms_pts
            composite = round(min(100.0, max(0.0, raw_score)), 2)
            if composite >= 65.0:
                marketing_action = "AGGRESSIVE_BOOST"
            elif composite >= 42.0:
                marketing_action = "TARGETED_CROSS_SELL"
            else:
                marketing_action = "ORGANIC_ONLY"

        # Determine dominant demand context for driver-aligned hero SKU & headline selection
        if holiday_active:
            active_driver = "FESTIVAL"
        elif precip_mm >= 5.0:
            active_driver = "RAIN"
        elif sports_int >= 0.55:
            active_driver = "SPORTS_MATCH"
        elif us_aqi >= 180.0 and apparent_temp_c < 35.0:
            active_driver = "AQI"
        elif apparent_temp_c >= 34.0:
            active_driver = "HEAT"
        elif us_aqi >= 180.0:
            active_driver = "AQI"
        elif is_morning:
            active_driver = "MORNING_RUSH"
        elif congestion >= 0.65:
            active_driver = "GRIDLOCK"
        else:
            active_driver = "BASELINE"

        driver_preferred_subgroups: dict[str, set[str]] = {
            "HEAT": {
                "SUN_HEAT_PROTECTION",
                "ICE_CREAM_TUBS_BARS",
                "HYDRATION_ELECTROLYTES",
                "COLD_BREW_PROTEIN_SHAKES",
                "GUT_DIGESTIVE_RELIEF",
                "DEO_WIPES_HYGIENE",
            },
            "RAIN": {
                "CHAI_COFFEE_PREMIX",
                "HOT_SNACKS_READY_MEALS",
                "UMBRELLAS_WINDPROOF",
                "RAINCOATS_PONCHOS",
                "MOSQUITO_VECTOR_CARE",
                "CHARGING_POWER_BACKUP",
                "BATTERIES_LIGHTING",
                "DISINFECTANTS_FLOOR_CARE",
            },
            "AQI": {
                "RESPIRATORY_MASKS",
                "PURIFIERS_FILTERS",
                "STEAM_THROAT_RELIEF",
                "DISINFECTANTS_FLOOR_CARE",
                "CHAI_COFFEE_PREMIX",
            },
            "SPORTS_MATCH": {
                "CHIPS_NACHOS_DIPS",
                "ICE_PARTY_MIXERS",
                "SODAS_MIXERS_ENERGY",
                "HOT_SNACKS_READY_MEALS",
                "DESSERTS_BITE_SWEETS",
                "GUT_DIGESTIVE_RELIEF",
            },
            "FESTIVAL": {
                "POOJA_RITUAL_KITS",
                "SWEETS_CHOCOLATE_BOXES",
                "GREETING_WRAP_PARTY",
                "SHAVING_QUICK_GROOM",
            },
            "MORNING_RUSH": {
                "CEREALS_OATS_GRANOLA",
                "SPREADS_JAMS_HONEY",
                "COLD_BREW_PROTEIN_SHAKES",
                "DAIRY_BREAD_EGGS",
            },
            "GRIDLOCK": {
                "COOKING_MEAL_KITS",
                "DAIRY_BREAD_EGGS",
                "DIAPERS_WIPES_BABY",
                "AUDIO_MOBILE_ESSENTIALS",
            },
            "BASELINE": set(),
        }
        preferred_sgs = driver_preferred_subgroups.get(active_driver, set())

        hero_skus = sorted(
            in_stock_skus,
            key=lambda s: (
                1 if s["sku_subgroup"] in preferred_sgs else 0,
                1 if s["stock_status"] == "OVERSTOCK_NEAR_EXPIRY" else 0,
                float(s["margin_pct"]),
                int(s["available_qty"]),
            ),
            reverse=True,
        )[:3]

        top_subgroups = [
            {
                "sku_subgroup": s["sku_subgroup"],
                "sku_id": s["sku_id"],
                "sku_name": s["sku_name"],
                "variations": s["variations"],
                "stock_status": s["stock_status"],
                "available_qty": s["available_qty"],
                "margin_pct": s["margin_pct"],
            }
            for s in hero_skus
        ]

        in_stock_ids = {s["sku_id"] for s in wms if s["stock_status"] != "OUT_OF_STOCK"}
        bundles = [
            r
            for r in cat_rules
            if r["antecedent_sku"] in in_stock_ids and r["consequent_sku"] in in_stock_ids
        ][:3]

        cat_queries = [
            str(q["query"])
            for q in (clickstream.get("trending_queries") or [])
            if q.get("sku_category") == cat
        ]
        headline = (
            CATALOG_BY_SKU[hero_skus[0]["sku_id"]].ad_hook
            if hero_skus and hero_skus[0]["sku_id"] in CATALOG_BY_SKU
            else f"Fast local delivery on {cat.replace('_', ' ').title()}"
        )

        recommendations.append(
            ProductRangeRecommendation(
                sku_category=cat,
                composite_score=composite,
                avg_margin_pct=avg_margin,
                marketing_action=marketing_action,
                wms_gate_status=wms_gate,
                available_units=available_units,
                near_expiry_units=near_expiry_units,
                factor_breakdown={
                    "weather_aqi": round(weather_pts, 2),
                    "sports_schedule": round(sports_pts, 2),
                    "road_traffic": round(traffic_pts, 2),
                    "app_clickstream": round(clickstream_pts, 2),
                    "pos_market_basket": round(basket_pts, 2),
                    "nearby_events_pois": round(nearby_pts, 2),
                    "wms_inventory_adj": round(wms_pts, 2),
                },
                top_subgroups=top_subgroups,
                hero_skus=hero_skus,
                recommended_bundles=bundles,
                trending_queries=cat_queries,
                suggested_ad_headline=headline,
                real_signal_score=real_signal_score,
                expected_demand_lift_pct=expected_demand_lift_pct,
                recommended_budget_multiplier=rec_budget_mult,
                recommended_stock_buffer_pct=rec_stock_buffer_pct,
            )
        )

    recommendations.sort(key=lambda rec: (-rec.real_signal_score, -rec.composite_score, rec.sku_category))
    top_rec = recommendations[0] if recommendations else None

    return {
        "pin_code": pin_code,
        "city_id": city_id,
        "evaluated_at_utc": ref.isoformat(),
        "taxonomy_summary": {
            "total_categories": len(SKU_CATEGORIES),
            "total_subgroups": len(SKU_SUBGROUPS),
            "total_variations": sum(len(s.variations) for s in PRODUCT_CATALOG),
        },
        "recommended_primary_range": top_rec.sku_category if top_rec and top_rec.composite_score > 0 else "GROCERY_ESSENTIALS",
        "recommended_primary_subgroup": (
            top_rec.top_subgroups[0]["sku_subgroup"]
            if top_rec and top_rec.top_subgroups
            else "DAIRY_BREAD_EGGS"
        ),
        "recommended_marketing_action": top_rec.marketing_action if top_rec else "ORGANIC_ONLY",
        "recommendations": [asdict(rec) for rec in recommendations],
        "signals": {
            "weather_aqi": {
                "precip_mm": round(precip_mm, 2),
                "apparent_temp_c": round(apparent_temp_c, 2),
                "us_aqi": int(round(us_aqi)),
            },
            "sports_schedule": sports,
            "road_traffic": traffic,
            "wms_summary": {
                "total_skus": len(wms),
                "out_of_stock_skus": sum(1 for s in wms if s["stock_status"] == "OUT_OF_STOCK"),
                "low_stock_skus": sum(1 for s in wms if s["stock_status"] == "LOW_STOCK"),
                "overstock_near_expiry_skus": sum(1 for s in wms if s["stock_status"] == "OVERSTOCK_NEAR_EXPIRY"),
                "data_source": wms[0]["data_source"] if wms else "synthetic:dark_store_wms",
            },
            "pos_market_basket": {
                "top_rules_count": len(rules),
                "top_rules": rules[:10],
                "data_source": "synthetic:first_party_pos_history",
            },
            "app_clickstream": clickstream,
            "nearby_events_pois": nearby,
        },
    }
