#!/usr/bin/env bash
# Restart Kafka broker while producer/consumers run — observe lag recovery.
set -euo pipefail
echo "Restarting Kafka broker (sap-kafka)..."
docker restart sap-kafka
echo "Waiting for broker health..."
sleep 15
docker exec sap-kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092 >/dev/null
echo "Broker is back. Check consumer lag in AKHQ: http://localhost:18080"
