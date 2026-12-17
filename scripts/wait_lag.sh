#!/usr/bin/env bash
# wait_lag.sh — дождаться, пока lag группы processor вернётся к нулю.
#
# Использование: ./scripts/wait_lag.sh [таймаут_сек]
set -euo pipefail
cd "$(dirname "$0")/.."

TIMEOUT="${1:-300}"
PROM="${PROM:-http://localhost:9090}"

lag() {
  curl -s --get "$PROM/api/v1/query" \
    --data-urlencode 'query=sum(kafka_consumergroup_lag{consumergroup="processor",topic="events"})' \
    | python3 -c 'import sys,json; r=json.load(sys.stdin)["data"]["result"]; print(int(float(r[0]["value"][1])) if r else 0)'
}

waited=0
while :; do
  current=$(lag)
  printf '  +%3ds lag = %s\n' "$waited" "$current"
  [ "$current" -eq 0 ] && break
  [ "$waited" -ge "$TIMEOUT" ] && { echo "  таймаут"; break; }
  sleep 5
  waited=$((waited + 5))
done
