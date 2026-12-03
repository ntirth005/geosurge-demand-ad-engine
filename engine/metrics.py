"""Prometheus metrics and rate-limiting helpers with graceful optional fallback."""

from __future__ import annotations

from typing import Any

try:
    from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
except ImportError:  # pragma: no cover - fallback when prometheus_client is absent in minimal test env
    CONTENT_TYPE_LATEST = "text/plain; version=0.0.4; charset=utf-8"

    class _NoOpMetric:
        def labels(self, **_kwargs: Any) -> _NoOpMetric:
            return self

        def inc(self, _amount: float = 1.0) -> None:
            return None

        def set(self, _value: float) -> None:
            return None

        def observe(self, _value: float) -> None:
            return None

    def Counter(*_args: Any, **_kwargs: Any) -> _NoOpMetric:
        return _NoOpMetric()

    def Gauge(*_args: Any, **_kwargs: Any) -> _NoOpMetric:
        return _NoOpMetric()

    def Histogram(*_args: Any, **_kwargs: Any) -> _NoOpMetric:
        return _NoOpMetric()

    def generate_latest() -> bytes:
        return b"# prometheus_client not installed\n"


BOOST_TRANSITIONS_TOTAL = Counter(
    "geosurge_boost_transitions_total",
    "Total hysteresis transitions and guardrail suppressions",
    ["action", "city_id"],
)

WEBHOOK_DISPATCH_DURATION_SECONDS = Histogram(
    "geosurge_webhook_dispatch_duration_seconds",
    "Outbound ad-platform webhook HTTP latency in seconds",
    ["platform", "action"],
)

WEBHOOK_FAILURES_TOTAL = Counter(
    "geosurge_webhook_failures_total",
    "Total outbound webhook deliveries that reached FAILED status",
    ["platform", "action"],
)

LATEST_SCORE_AGE_SECONDS = Gauge(
    "geosurge_latest_score_age_seconds",
    "Age in seconds of the newest gold_demand_scores batch",
)

DLQ_MESSAGES_1H = Gauge(
    "geosurge_dlq_messages_1h",
    "Count of ingestion DLQ messages observed in the trailing 1 hour",
)


def render_prometheus_metrics() -> tuple[bytes, str]:
    """Return Prometheus exposition bytes and content type."""
    return generate_latest(), CONTENT_TYPE_LATEST
