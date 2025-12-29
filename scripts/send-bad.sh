#!/usr/bin/env bash
set -euo pipefail

echo "==> Sending bad message to topic 'orders' (not-a-json)..."
echo "not-a-json" | docker compose exec -T kafka bash -lc "kafka-console-producer --bootstrap-server kafka:29092 --topic orders"
echo "==> Done. Check logs and topic orders.dlq in Kafka UI."
