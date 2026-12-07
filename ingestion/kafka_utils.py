"""Shared Kafka producer, DLQ publisher, HTTP retry helper, and graceful SIGTERM utilities."""

from __future__ import annotations

import json
import logging
import os
import random
import signal
import threading
import time
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

logger = logging.getLogger("geosurge.ingestion")

DEFAULT_USER_AGENT = "GeoSurge-Poller/1.0 (+https://github.com/geosurge-demand-ad-engine)"
DLQ_TOPIC = "dlq.ingestion.errors"


class GracefulShutdown:
    """Thread-safe SIGTERM/SIGINT shutdown coordinator for ingestion daemons."""

    def __init__(self) -> None:
        self.stop_event = threading.Event()

    def register(self) -> None:
        def _handler(signum: int, _frame: Any) -> None:
            logger.info("Received signal %s; initiating graceful shutdown...", signum)
            self.stop_event.set()

        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGTERM, _handler)
            signal.signal(signal.SIGINT, _handler)

    @property
    def is_stopping(self) -> bool:
        return self.stop_event.is_set()

    def sleep(self, seconds: float) -> None:
        self.stop_event.wait(timeout=max(0.0, seconds))


class KafkaEventPublisher:
    """Thin wrapper around confluent_kafka.Producer with JSON serialization and DLQ routing."""

    def __init__(self, client_id: str, bootstrap_servers: str | None = None) -> None:
        from confluent_kafka import Producer

        servers = bootstrap_servers or os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
        self._producer = Producer(
            {
                "bootstrap.servers": servers,
                "client.id": client_id,
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 20,
                "compression.type": "lz4",
                "retries": 5,
            }
        )
        self.client_id = client_id

    @staticmethod
    def _delivery_cb(err: Any, msg: Any) -> None:
        if err is not None:
            logger.error("Kafka delivery failed for topic=%s: %s", msg.topic() if msg else "unknown", err)

    def publish_model(self, topic: str, key: str, model: Any) -> None:
        """Serialize a Pydantic v2 model to UTF-8 JSON and produce to Kafka."""
        payload_bytes = model.model_dump_json().encode("utf-8")
        self._producer.produce(
            topic=topic,
            key=key.encode("utf-8"),
            value=payload_bytes,
            on_delivery=self._delivery_cb,
        )
        self._producer.poll(0)

    def publish_json(self, topic: str, key: str, payload: dict[str, Any]) -> None:
        """Serialize a JSON-compatible dictionary to UTF-8 bytes and produce to Kafka."""
        payload_bytes = json.dumps(payload, default=str).encode("utf-8")
        self._producer.produce(
            topic=topic,
            key=key.encode("utf-8"),
            value=payload_bytes,
            on_delivery=self._delivery_cb,
        )
        self._producer.poll(0)

    def publish_dlq(
        self,
        source_topic: str,
        producer_service: str,
        error: Exception | str,
        raw_payload: Any,
    ) -> None:
        """Publish a structured DLQEvent to `dlq.ingestion.errors` without crashing the loop."""
        error_type = type(error).__name__ if isinstance(error, Exception) else "IngestionError"
        error_message = str(error)[:1900]
        raw_str = raw_payload if isinstance(raw_payload, str) else json.dumps(raw_payload, default=str)
        try:
            try:
                from shared.schemas import DLQEvent

                dlq_event = DLQEvent(
                    source_topic=source_topic,
                    producer_service=producer_service,
                    error_type=error_type,
                    error_message=error_message,
                    raw_payload=raw_str[:8000],
                )
                self.publish_model(topic=DLQ_TOPIC, key=source_topic, model=dlq_event)
            except ImportError:
                self.publish_json(
                    topic=DLQ_TOPIC,
                    key=source_topic,
                    payload={
                        "error_id": str(uuid4()),
                        "failed_at_utc": datetime.now(UTC).isoformat(),
                        "source_topic": source_topic,
                        "producer_service": producer_service,
                        "error_type": error_type,
                        "error_message": error_message,
                        "raw_payload": raw_str[:8000],
                    },
                )
        except Exception as dlq_exc:  # pragma: no cover - defensive last resort
            logger.exception("Failed to emit DLQ record: %s", dlq_exc)

    def flush(self, timeout: float = 10.0) -> int:
        """Flush buffered messages on cycle end or SIGTERM shutdown."""
        return int(self._producer.flush(timeout=timeout))


def fetch_json_with_retries(
    client: Any,
    url: str,
    params: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    max_attempts: int = 3,
    base_backoff_sec: float = 1.0,
) -> Any:
    """Execute HTTP GET with explicit timeouts, User-Agent, and exponential backoff on 429/5xx."""
    import httpx

    req_headers = {"User-Agent": DEFAULT_USER_AGENT}
    if headers:
        req_headers.update(headers)

    last_exc: Exception | None = None
    for attempt in range(1, max_attempts + 1):
        try:
            resp = client.get(url, params=params, headers=req_headers)
            if resp.status_code in (429, 500, 502, 503, 504):
                raise httpx.HTTPStatusError(
                    f"Transient upstream HTTP {resp.status_code}",
                    request=resp.request,
                    response=resp,
                )
            resp.raise_for_status()
            return resp.json()
        except (httpx.TimeoutException, httpx.TransportError, httpx.HTTPStatusError) as exc:
            last_exc = exc
            if isinstance(exc, httpx.HTTPStatusError) and exc.response.status_code < 500 and exc.response.status_code != 429:
                raise
            if attempt >= max_attempts:
                break
            sleep_sec = base_backoff_sec * (2 ** (attempt - 1)) + random.uniform(0.05, 0.35)
            logger.warning(
                "HTTP retry %d/%d for %s after error (%s); sleeping %.2fs",
                attempt,
                max_attempts,
                url,
                exc,
                sleep_sec,
            )
            time.sleep(sleep_sec)

    assert last_exc is not None
    raise last_exc
