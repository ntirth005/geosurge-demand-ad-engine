#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}"
KAFKA_TOPICS_BIN="/opt/kafka/bin/kafka-topics.sh"

echo "[kafka-init] Waiting for Kafka broker at ${BOOTSTRAP}..."
for attempt in $(seq 1 30); do
  if "${KAFKA_TOPICS_BIN}" --bootstrap-server "${BOOTSTRAP}" --list >/dev/null 2>&1; then
    echo "[kafka-init] Broker is ready."
    break
  fi
  if [ "${attempt}" -eq 30 ]; then
    echo "[kafka-init] ERROR: Kafka broker did not become ready in time." >&2
    exit 1
  fi
  sleep 2
done

create_topic() {
  local topic="$1"
  local partitions="$2"
  local retention_ms="$3"
  echo "[kafka-init] Ensuring topic '${topic}' (partitions=${partitions}, retention.ms=${retention_ms})..."
  "${KAFKA_TOPICS_BIN}" \
    --bootstrap-server "${BOOTSTRAP}" \
    --create \
    --if-not-exists \
    --topic "${topic}" \
    --partitions "${partitions}" \
    --replication-factor 1 \
    --config "retention.ms=${retention_ms}"
}

# Frozen Kafka topic contracts (Doc 2 Section 2.3)
create_topic "weather.raw.hourly" 6 604800000     # 7 days
create_topic "events.local.feed" 3 2592000000     # 30 days
create_topic "orders.pos.stream" 6 604800000      # 7 days
create_topic "dlq.ingestion.errors" 3 1209600000  # 14 days

# Multi-Factor Product Assortment Signal Streams (Doc 8 — legacy + migrated isolated connectors)
create_topic "signals.sports.schedule" 3 604800000  # 7 days
create_topic "signals.road.traffic" 6 259200000     # 3 days
create_topic "signals.wms.inventory" 6 259200000    # 3 days
create_topic "signals.app.clickstream" 6 259200000  # 3 days
create_topic "signals.nearby.pois" 3 2592000000     # 30 days

# 7-Pillar Big-Picture Signal Streams (auto-discovered via PySpark subscribePattern="signals\\..*")
create_topic "signals.weather.momentum" 6 604800000   # 7 days (Open-Meteo 6h forecast + 7d anomaly)
create_topic "signals.disruptions.news" 3 604800000   # 7 days (Google News India RSS + NLP)
create_topic "signals.search.trends" 3 604800000      # 7 days (Google Trends India Daily Rising RSS)
create_topic "signals.market.competition" 6 259200000 # 3 days (Causal Rival ETA & Ad CPM Pulse)

echo "[kafka-init] Active topics:"
"${KAFKA_TOPICS_BIN}" --bootstrap-server "${BOOTSTRAP}" --list
