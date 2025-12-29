#!/usr/bin/env bash
set -euo pipefail

N="${1:-3}"
echo "==> Scaling billing to ${N} instances..."
docker compose up -d --scale billing="${N}"

echo
echo "==> Consumer group describe: billing"
docker compose exec -T kafka bash -lc "kafka-consumer-groups --bootstrap-server kafka:29092 --describe --group billing || true"
