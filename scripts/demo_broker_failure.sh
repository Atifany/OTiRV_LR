#!/usr/bin/env bash
# Демонстрация отказа одного брокера и его возврата в кластер.
# Показывает метрики kafka-exporter и роль брокера до/во время/после отказа.
#
# Параметры (через переменные окружения):
#   DOWN_SECONDS  сколько секунд держать брокер выключенным (по умолчанию 15)
#   BROKER        конкретный брокер: kafka1 | kafka2 | kafka3
#   ROLE          выбрать брокера по роли в кворуме KRaft: leader | follower
#                 (если задан ROLE, он имеет приоритет над BROKER)
#
# Использование:
#   ./scripts/demo_broker_failure.sh
#   DOWN_SECONDS=30 ./scripts/demo_broker_failure.sh
#   ROLE=leader   DOWN_SECONDS=20 ./scripts/demo_broker_failure.sh
#   ROLE=follower DOWN_SECONDS=20 ./scripts/demo_broker_failure.sh
#   BROKER=kafka2 DOWN_SECONDS=10 ./scripts/demo_broker_failure.sh
set -uo pipefail

BROKER="${BROKER:-}"
ROLE="${ROLE:-}"
DOWN_SECONDS="${DOWN_SECONDS:-15}"
EXPORTER_URL="${EXPORTER_URL:-http://localhost:9308/metrics}"

# Читает статус кворума с любого живого контроллера (kafka1..3).
quorum_status() {
  local c out
  for c in kafka1 kafka2 kafka3; do
    out="$(docker compose exec -T "$c" /opt/kafka/bin/kafka-metadata-quorum.sh \
      --bootstrap-controller "${c}:9093" describe --status 2>/dev/null)"
    if [ -n "$out" ]; then
      echo "$out"
      return 0
    fi
  done
  return 1
}

# Текущий лидер кворума (id брокера) или пусто, если определить не удалось.
quorum_leader_id() {
  quorum_status | awk -F: '/LeaderId:/ {gsub(/[[:space:]]/, "", $2); print $2}'
}

# Число партиций топика, где данный брокер — лидер.
leader_partitions_of() {
  local bid="$1"
  docker compose exec -T kafka1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka1:9092 --describe --topic "${TOPIC:-sensor-readings}" 2>/dev/null \
    | awk -v b="$bid" '{for(i=1;i<=NF;i++) if($i=="Leader:" && $(i+1)==b) c++} END{print c+0}'
}

# Печатает brokers, число under-replicated партиций и лидера кворума.
show_metrics() {
  local label="$1"
  local metrics
  if ! metrics="$(curl -sf "$EXPORTER_URL")"; then
    echo "  [$label] exporter недоступен ($EXPORTER_URL) — метрики пропущены"
    return 0
  fi
  local brokers under lid
  brokers="$(echo "$metrics" | grep -a '^kafka_brokers ' | awk '{print $2}' || true)"
  under="$(echo "$metrics" | grep -a '^kafka_topic_partition_under_replicated_partition{' | grep -ac ' 1$' || true)"
  lid="$(quorum_leader_id || true)"
  echo "  [$label] kafka_brokers=${brokers:-?}  under-replicated=${under:-?}  quorum-leader=kafka${lid:-?}"
}

# --- Выбор целевого брокера ---
leader_id="$(quorum_leader_id || true)"

if [ -n "$ROLE" ]; then
  case "$ROLE" in
    leader)
      [ -n "$leader_id" ] || { echo "Не удалось определить лидера кворума"; exit 1; }
      target="kafka${leader_id}"
      ;;
    follower)
      follower_id=""
      for v in $(quorum_status | grep -oE '"id": *[0-9]+' | awk -F: '{gsub(/[[:space:]]/, "", $2); print $2}'); do
        if [ "$v" != "$leader_id" ]; then
          follower_id="$v"
          break
        fi
      done
      [ -n "$follower_id" ] || { echo "Не удалось определить фолловера кворума"; exit 1; }
      target="kafka${follower_id}"
      ;;
    *)
      echo "ROLE должен быть 'leader' или 'follower' (получено: '$ROLE')"
      exit 1
      ;;
  esac
else
  target="${BROKER:-kafka3}"
fi

broker_id="${target#kafka}"

# Роль выбранного брокера для наглядности.
if [ "$broker_id" = "$leader_id" ]; then
  role_label="лидер кворума контроллеров"
else
  role_label="фолловер кворума"
fi
part_leader="$(leader_partitions_of "$broker_id" || true)"

echo "=== Отказ брокера: $target на ${DOWN_SECONDS}s ==="
echo "  роль: $role_label; лидер партиций: ${part_leader:-?}"
show_metrics "до отказа"

echo ">>> Останавливаю $target ..."
docker compose stop "$target" >/dev/null 2>&1 || { echo "Не удалось остановить $target"; exit 1; }

# Ждём, пока exporter зафиксирует отказ: появятся under-replicated партиции
# (до 40s; exporter опрашивает брокеров периодически).
echo ">>> Жду, пока exporter зафиксирует отказ (до 40s) ..."
for _ in $(seq 1 8); do
  sleep 5
  under="$(curl -sf "$EXPORTER_URL" | grep -a '^kafka_topic_partition_under_replicated_partition{' | grep -ac ' 1$' || true)"
  if [ "${under:-0}" -gt 0 ]; then
    break
  fi
done
show_metrics "во время отказа"

echo ">>> Держу брокер выключенным ещё до ${DOWN_SECONDS}s ..."
sleep "$DOWN_SECONDS"

echo ">>> Возвращаю $target ..."
docker compose start "$target" >/dev/null 2>&1 || { echo "Не удалось запустить $target"; exit 1; }

echo ">>> Жду восстановления ISR (до 60s) ..."
for _ in $(seq 1 12); do
  sleep 5
  under="$(curl -sf "$EXPORTER_URL" | grep -a '^kafka_topic_partition_under_replicated_partition{' | grep -ac ' 1$' || true)"
  if [ "${under:-1}" -eq 0 ]; then
    break
  fi
done
show_metrics "после восстановления"

echo "=== Готово: $target снова в кластере ==="
docker compose ps "$target" --format '  статус: {{.Status}}' || true
