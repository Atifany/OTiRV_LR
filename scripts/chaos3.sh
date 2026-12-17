#!/usr/bin/env bash
# chaos3.sh — хаос-тест 3: отказ брокера Kafka.
#
# Порядок ровно как в CHAOS.md:
#   1. снимок   2. stop kafka-3   3. снимок   4. start kafka-3   5. снимок
#
# Использование: ./scripts/chaos3.sh [секунды ожидания]
set -euo pipefail
cd "$(dirname "$0")/.."

WAIT="${1:-20}"

echo "=== 1. снимок ==="
./scripts/snapshot.sh

echo
echo "=== 2. stop kafka-3 ==="
docker compose --progress quiet stop kafka-3

echo
echo "=== 3. ждём ${WAIT} с ==="
sleep "$WAIT"

echo
echo "=== 4. снимок ==="
./scripts/snapshot.sh

echo
echo "=== 5. start kafka-3 ==="
docker compose --progress quiet start kafka-3

echo
echo "=== 6. ждём ${WAIT} с ==="
sleep "$WAIT"

echo
echo "=== 7. снимок ==="
./scripts/snapshot.sh
