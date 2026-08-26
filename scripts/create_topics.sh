#!/usr/bin/env bash
# Create the pipeline topics. Idempotent — safe to re-run.
set -eu

BIN=/opt/kafka/bin/kafka-topics.sh
BOOTSTRAP=localhost:9092

create() {
  docker exec sap-kafka "$BIN" --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists --topic "$1" --partitions "$2" --replication-factor 1
}

create market.trades.raw 12
create market.trades.anomalies 6
create market.trades.flagged 3
create market.trades.incidents 1
create market.trades.dlq 3

echo "--- topics ---"
docker exec sap-kafka "$BIN" --bootstrap-server "$BOOTSTRAP" --list
