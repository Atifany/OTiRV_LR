#!/usr/bin/env bash
# chaos1.sh — хаос-тест 1: отказ процессора (SIGKILL).
#
# Порядок ровно как в CHAOS.md:
#   1. снимок         2. kill processor     3. подождать
#   4. снимок         5. start processor    6. дождаться lag=0, снимок
#
# Использование: ./scripts/chaos1.sh [секунды простоя]
set -euo pipefail
cd "$(dirname "$0")/.."

DOWNTIME="${1:-45}"

echo "=== 1. снимок ==="
./scripts/snapshot.sh

echo
echo "=== 2. kill processor ==="
docker compose --progress quiet kill processor

echo
echo "=== 3. ждём ${DOWNTIME} с ==="
sleep "$DOWNTIME"

echo
echo "=== 4. снимок ==="
./scripts/snapshot.sh

echo
echo "=== 5. start processor ==="
docker compose --progress quiet start processor

echo
echo "=== 6. ждём lag = 0 ==="
./scripts/wait_lag.sh

echo
echo "=== снимок ==="
./scripts/snapshot.sh
