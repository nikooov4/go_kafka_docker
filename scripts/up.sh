#!/usr/bin/env bash
set -euo pipefail

API_URL="${API_URL:-http://localhost:18080}"
KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka:29092}"

echo "==> Starting stack (Docker Compose)..."
docker compose up -d --build

echo
echo "==> Waiting for Kafka to be ready..."
for i in {1..60}; do
  if docker compose exec -T kafka bash -lc "kafka-topics --bootstrap-server ${KAFKA_BOOTSTRAP} --list >/dev/null 2>&1"; then
    echo "Kafka is ready."
    break
  fi
  sleep 2
  if [[ "$i" == "60" ]]; then
    echo "ERROR: Kafka did not become ready in time."
    exit 1
  fi
done

echo
echo "==> Ensuring required topics exist..."
# Список нужных топиков:
REQUIRED_TOPICS=("orders" "payments" "shipments" "orders.dlq")

# Получаем текущий список топиков
TOPICS="$(docker compose exec -T kafka bash -lc "kafka-topics --bootstrap-server ${KAFKA_BOOTSTRAP} --list || true")"

create_topic () {
  local name="$1"
  local partitions="$2"
  echo "Creating topic: $name (partitions=$partitions)"
  docker compose exec -T kafka bash -lc "kafka-topics --bootstrap-server ${KAFKA_BOOTSTRAP} --create --if-not-exists --topic ${name} --partitions ${partitions} --replication-factor 1"
}

# Создаём если не существуют
echo "$TOPICS" | grep -q "^orders$"     || create_topic "orders" 3
echo "$TOPICS" | grep -q "^payments$"   || create_topic "payments" 3
echo "$TOPICS" | grep -q "^shipments$"  || create_topic "shipments" 3
echo "$TOPICS" | grep -q "^orders\.dlq$"|| create_topic "orders.dlq" 1

echo
echo "==> Restarting app services to refresh Kafka metadata..."
docker compose restart api billing warehouse audit >/dev/null

echo
echo "==> Waiting for API health (${API_URL}/health)..."
for i in {1..60}; do
  if curl -fsS "${API_URL}/health" >/dev/null 2>&1; then
    echo "API is healthy."
    break
  fi
  sleep 1
  if [[ "$i" == "60" ]]; then
    echo "ERROR: API did not become healthy in time."
    echo "Try: docker compose logs api --tail=200"
    exit 1
  fi
done

echo
echo "==> DONE."
echo "API:      ${API_URL}"
echo "Health:   ${API_URL}/health"
echo "Orders:   POST ${API_URL}/orders"
echo "Kafka UI: http://localhost:8085"
