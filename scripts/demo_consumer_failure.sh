#!/usr/bin/env bash
# Демонстрация отказа консьюмера группы на заданное время.
# Показывает распределение партиций и лаг до/во время/после отказа
# (rebalance при уходе и возврате консьюмера).
#
# Параметры (переменные окружения):
#   CONSUMER      консьюмер для отказа:
#                   consumer      — весь сервис (все реплики)
#                   consumer-2    — конкретная реплика (container otirv_lr-consumer-2)
#   DOWN_SECONDS  сколько секунд держать консьюмер остановленным (по умолчанию 15)
#   GROUP         имя консьюмеров (по умолчанию sensor-aggregator)
#
# Использование:
#   ./scripts/demo_consumer_failure.sh
#   CONSUMER=consumer-2 DOWN_SECONDS=30 ./scripts/demo_consumer_failure.sh
set -uo pipefail

CONSUMER="${CONSUMER:-consumer}"
DOWN_SECONDS="${DOWN_SECONDS:-15}"
GROUP="${GROUP:-sensor-aggregator}"
BOOTSTRAP="kafka1:9092"

case "$CONSUMER" in
  consumer|consumer-[0-9]*) ;;
  *)
    echo "CONSUMER должен быть 'consumer' (весь сервис) или 'consumer-<N>' (реплика)"
    echo "получено: '$CONSUMER'"
    exit 1
    ;;
esac

# Остановить цель: конкретная реплика — docker stop по имени контейнера
# (реплики называются otirv_lr-consumer-<N> без суффикса -1),
# весь сервис — docker compose stop.
stop_target() {
  if [[ "$CONSUMER" == consumer-* ]]; then
    docker stop "otirv_lr-${CONSUMER}" >/dev/null 2>&1
  else
    docker compose stop "$CONSUMER" >/dev/null 2>&1
  fi
}

start_target() {
  if [[ "$CONSUMER" == consumer-* ]]; then
    docker start "otirv_lr-${CONSUMER}" >/dev/null 2>&1
  else
    docker compose start "$CONSUMER" >/dev/null 2>&1
  fi
}

# Число уникальных владельцев партиций в группе.
owners_count() {
  docker compose exec -T kafka1 /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server "$BOOTSTRAP" --describe --group "$GROUP" 2>/dev/null \
    | awk '$1 == "GROUP" || $3 == "PARTITION" {next} NF >= 7 && $7 != "-" {print $7}' \
    | sort -u | wc -l | tr -d ' '
}

# Описание группы: распределение партиций по консьюмерам + суммарный лаг.
describe_group() {
  local label="$1"
  local out
  out="$(docker compose exec -T kafka1 /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server "$BOOTSTRAP" --describe --group "$GROUP" 2>/dev/null)"
  if [ -z "$out" ]; then
    echo "  [$label] группа $GROUP не найдена (нет активных консьюмеров?)"
    return 0
  fi
  echo "  [$label] распределение партиций и лаг:"
  echo "$out" | awk '$1 == "GROUP" || $3 == "PARTITION" {next}
    NF >= 7 {
      cid = $7
      if (cid == "-") cid = "(нет владельца)"
      part[cid] = part[cid] " " $3
      lag += $6
    }
    END {
      for (c in part) printf "    %s -> партиции:%s\n", c, part[c]
      printf "    суммарный LAG: %d\n", lag
    }'
}

echo "=== Отказ консьюмера: $CONSUMER на ${DOWN_SECONDS}s (группа $GROUP) ==="
describe_group "до отказа"
owners_before="$(owners_count)"
echo "  [до отказа] активных консьюмеров: ${owners_before}"

echo ">>> Останавливаю $CONSUMER ..."
stop_target || { echo "Не удалось остановить $CONSUMER"; exit 1; }

# Ждём rebalance: владельцы партиций должны стать меньше прежнего.
echo ">>> Жду rebalance (до 60s) ..."
for _ in $(seq 1 12); do
  sleep 5
  owners_now="$(owners_count)"
  if [ "${owners_now:-99}" -lt "$owners_before" ]; then
    break
  fi
done
describe_group "во время отказа"

echo ">>> Держу консьюмер остановленным ещё до ${DOWN_SECONDS}s ..."
sleep "$DOWN_SECONDS"

echo ">>> Возвращаю $CONSUMER ..."
start_target || { echo "Не удалось запустить $CONSUMER"; exit 1; }

# Ждём повторного rebalance: снова прежнее число владельцев.
echo ">>> Жду повторного rebalance (до 60s) ..."
for _ in $(seq 1 12); do
  sleep 5
  owners_now="$(owners_count)"
  if [ "${owners_now:-0}" -ge "$owners_before" ]; then
    break
  fi
done
describe_group "после восстановления"

echo "=== Готово: $CONSUMER снова в группе ==="
if [[ "$CONSUMER" == consumer-* ]]; then
  docker ps --format '  {{.Names}}: {{.Status}}' | grep "otirv_lr-${CONSUMER}\b" || true
else
  docker compose ps "$CONSUMER" --format '  статус: {{.Status}}' || true
fi
