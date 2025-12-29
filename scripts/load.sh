#!/usr/bin/env bash
set -euo pipefail

API_URL="${API_URL:-http://localhost:18080}"
N="${1:-200}"          # сколько заказов
CONC="${2:-20}"        # параллельность (сколько запросов одновременно)

echo "==> Load test: N=${N}, concurrency=${CONC}, url=${API_URL}"

# Проверим, что API живо
curl -fsS "${API_URL}/health" >/dev/null || { echo "API not healthy"; exit 1; }

# Генерация заказов + параллельная отправка
# xargs -P делает параллельно CONC процессов
seq 1 "${N}" | xargs -I{} -P "${CONC}" bash -lc "
  curl -s -o /dev/null -w '%{http_code}\n' \
    -X POST '${API_URL}/orders' \
    -H 'Content-Type: application/json' \
    -d '{\"customerId\":\"cust-{}\",\"items\":[{\"sku\":\"book\",\"qty\":1,\"priceCents\":100}]}' \
  | grep -q '^201$' || echo 'Request {} failed'
"

echo "==> Done."
echo "Check Kafka UI: http://localhost:8085 (topics: orders/payments/shipments/orders.dlq)"
