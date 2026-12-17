#!/usr/bin/env bash
# chaos4.sh — хаос-тест 4: отравленные сообщения (poison).
#
# Порядок ровно как в CHAOS.md:
#   1. снимок   2. вбросить 14 невалидных   3. ждём lag = 0   4. снимок
#
# Логи конкретных poison-сообщений в скрипт намеренно не включены — их удобнее
# смотреть в Docker Desktop.
#
# Использование: ./scripts/chaos4.sh
set -euo pipefail
cd "$(dirname "$0")/.."

echo "=== 1. снимок ==="
./scripts/snapshot.sh

echo
echo "=== 2. poison ==="
docker compose --progress quiet run --rm poison

echo
echo "=== 3. ждём lag = 0 ==="
./scripts/wait_lag.sh
sleep 10   # даём kafka-exporter и Prometheus снять новый оффсет DLQ

echo
echo "=== 4. снимок ==="
./scripts/snapshot.sh
