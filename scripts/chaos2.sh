#!/usr/bin/env bash
# chaos2.sh — хаос-тест 2: отказ приёмника (PostgreSQL).
#
# Порядок ровно как в CHAOS.md:
#   1. снимок         2. stop sink       3. ждём аварию
#   4. start sink     5. ждём lag = 0    6. снимок
#
# Логи процессора (ретраи, FATAL, рестарты политикой unless-stopped) в скрипт
# намеренно не включены — их удобнее смотреть в Docker Desktop.
#
# Использование: ./scripts/chaos2.sh [секунды простоя]
set -euo pipefail
cd "$(dirname "$0")/.."

DOWNTIME="${1:-60}"

echo "=== 1. снимок ==="
./scripts/snapshot.sh

echo
echo "=== 2. stop sink ==="
docker compose --progress quiet stop sink

echo
echo "=== 3. ждём ${DOWNTIME} с ==="
sleep "$DOWNTIME"

echo
echo "=== 4. start sink ==="
docker compose --progress quiet start sink

echo
echo "=== 5. ждём lag = 0 ==="
./scripts/wait_lag.sh

echo
echo "=== 6. снимок ==="
./scripts/snapshot.sh
