#!/usr/bin/env bash
set -euo pipefail

TOPIC="${1:-orders}"
echo "==> Consuming from topic: ${TOPIC}"
docker compose exec -T kafka bash -lc "kafka-console-consumer --bootstrap-server kafka:29092 --topic ${TOPIC} --from-beginning --property print.key=true --property key.separator=' | '"
