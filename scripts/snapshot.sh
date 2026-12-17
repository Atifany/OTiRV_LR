#!/usr/bin/env bash
# Снимок состояния пайплайна для хаос-тестов (CHAOS.md).
#
# Печатает всё, что нужно для проверки инвариантов:
#   И1 нет потерь : Δ(leo) = Δ(processed) + Δ(dlq) + lag
#   И2 нет дублей : processed = unique
#   И3 нет дыр    : count(distinct seq) = max(seq) - min(seq) + 1
set -euo pipefail

PROM="${PROM:-http://localhost:9090}"
# Необязательный ISO-таймстемп начала теста: И3 считается только по событиям,
# обработанным после него. Иначе ручные тестовые события (например seq=999999)
# выглядят как гигантская дыра в последовательности.
SINCE="${1:-}"

query() {
  curl -s --get "$PROM/api/v1/query" --data-urlencode "query=$1" \
    | python3 -c 'import sys,json; r=json.load(sys.stdin)["data"]["result"]; print(r[0]["value"][1] if r else "нет данных")'
}

echo "--- $(date -u +%Y-%m-%dT%H:%M:%SZ) ---"

printf '%-18s = %s\n' leo_events      "$(query 'sum(kafka_topic_partition_current_offset{topic="events"})')"
printf '%-18s = %s\n' committed       "$(query 'sum(kafka_consumergroup_current_offset{consumergroup="processor",topic="events"})')"
printf '%-18s = %s\n' lag             "$(query 'sum(kafka_consumergroup_lag{consumergroup="processor",topic="events"})')"
printf '%-18s = %s\n' members         "$(query 'max(kafka_consumergroup_members{consumergroup="processor"})')"
printf '%-18s = %s\n' dlq             "$(query 'sum(kafka_topic_partition_current_offset{topic="events.dlq"})')"
# Подавленные дубли — из последней строки stats: в логе процессора.
# Счётчик живёт в памяти процесса и сбрасывается при его перезапуске.
DUP=$(docker compose logs processor 2>/dev/null | grep 'stats:' | tail -1 \
      | sed -n 's/.*duplicates=\([0-9][0-9]*\).*/\1/p' || true)
printf '%-18s = %s\n' duplicates      "${DUP:-нет данных}"
printf '%-18s = %s\n' under_repl      "$(query 'sum(kafka_topic_partition_under_replicated_partition{topic="events"})')"
printf '%-18s = %s\n' produced_msg_s  "$(query 'sum(rate(kafka_topic_partition_current_offset{topic="events"}[1m]))')"
printf '%-18s = %s\n' processed_msg_s "$(query 'sum(rate(kafka_consumergroup_current_offset{consumergroup="processor",topic="events"}[1m]))')"

echo "--- приёмник ---"
docker compose exec -T sink psql -U pipeline -d pipeline -tAc "
  select 'processed=' || count(*) || ' unique=' || count(distinct event_id)
  from processed_events"

echo "--- дыры в последовательности (И3) ---"
if [ -n "$SINCE" ]; then
  echo "окно: processed_at >= $SINCE"
  WHERE="where processed_at >= '$SINCE'"
else
  echo "окно: всё время (для чистого отчёта передайте ISO-таймстемп начала теста)"
  WHERE=""
fi
docker compose exec -T sink psql -U pipeline -d pipeline -tAc "
  select coalesce(string_agg(sensor_id || ': holes=' || holes, ' '), 'нет данных')
  from (
    select sensor_id,
           (max(seq) - min(seq) + 1) - count(distinct seq) as holes
    from processed_events $WHERE group by sensor_id
  ) s"
