#!/usr/bin/env bash
# Создание топика sensor-readings с репликацией.
# 6 партиций — чтобы два консьюмера реально делили нагрузку (по 3 каждому).
# RF=3       — каждая партиция в 3 копиях на разных брокерах.
# minISR=2   — запись разрешена, пока живы лидер + минимум 1 реплика.
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP:-kafka1:9092}"
TOPIC="${TOPIC:-sensor-readings}"
PARTITIONS="${PARTITIONS:-6}"
RF="${RF:-3}"
MIN_ISR="${MIN_ISR:-2}"

KAFKA_TOPICS=/opt/kafka/bin/kafka-topics.sh

docker compose exec -T kafka1 "$KAFKA_TOPICS" \
  --bootstrap-server "$BOOTSTRAP" \
  --create --if-not-exists \
  --topic "$TOPIC" \
  --partitions "$PARTITIONS" \
  --replication-factor "$RF" \
  --config "min.insync.replicas=$MIN_ISR" \
  --config "unclean.leader.election.enable=false"

echo "=== describe $TOPIC ==="
docker compose exec -T kafka1 "$KAFKA_TOPICS" \
  --bootstrap-server "$BOOTSTRAP" \
  --describe --topic "$TOPIC"
