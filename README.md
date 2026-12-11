# Облачные Технологии и Распределенные Вычисления ЛР5

сообщение в kafka - это ключ-значение + метадата(топик, партиция, оффсет, таймстемп)
RF(replication factor) - сколько реплик под каждую партицию. не может быть больше числа брокеров.
minISR(min in-sync replicas) - минимальное число реплик партиций синхронизированных с лидером необходимое для разрешения записи в партицию
Консьюмеров НЕ больше чем партиций. Иначе лишние консьюмеры не получат сообщений.
Каждый ключ всегда в одной партици, но не наоборот.
Ключ определяет партицию куда попадет сообщение
В пределах одной партиции события идут по порядку. Сообщения без ключа перемешиваются между партициями и могут идти вперемешку не по таймстемпу
В данном случае получается 1 продьюсер = 1 консьюмер
acks = 0 - выстрелил и забыл (продюсер не ждет подтверждения получения сообщения)
acks = 1 - продюсер ждет подтверждение только от лидера
acks = all - продюсер ждет подтверждение от всех реплик in-sync replicas


## Milestone 1 — Кластер KRaft (3 combined-узла)

### Запустить кластер целиком
```bash
docker compose up -d
```

### Посмотреть статус всех узлов (должны быть healthy)
```bash
docker compose ps
```

### Проверить кворум KRaft (лидер + 3 voters)
```bash
docker compose exec -T kafka1 /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-controller kafka1:9093 describe --status
```
Ожидаем: непустой `LeaderId`, в `CurrentVoters` узлы 1, 2 и 3, `MaxFollowerLag: 0`.

### Посмотреть список зарегистрированных брокеров
```bash
docker compose exec -T kafka1 /opt/kafka/bin/kafka-broker-api-versions.sh \
  --bootstrap-server kafka1:9092 | grep "id:"
```
Ожидаем: id 1, 2, 3 с `isFenced: false`.

### Выключить одного члена кластера и убедиться, что кворум жив
```bash
docker compose stop kafka3
docker compose exec -T kafka1 /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-controller kafka1:9093 describe --status
```
Ожидаем: лидер остался, `MaxFollowerLag` растёт по отключённой ноде — но 2 из 3 голосов
достаточно, кластер продолжает работать.

### Вернуть узел в строй
```bash
docker compose start kafka3
docker compose ps kafka3   # снова healthy
```

### Полностью остановить и убрать кластер
```bash
docker compose down              # остановить контейнеры (данные в volumes остаются)
docker compose down -v          # то же + удалить volumes (чистый старт)
```

## Сводка: главные демонстрационные команды

настройки ролей controller-broker и RF и minISR в docker-compose.yml
akcs=all захардкожен в продюсере

Все ключевые сценарии в одном месте. Каждый пункт можно выполнить независимо.

### 1. Отказ брокера (симуляция по имени и роли)
```bash
./scripts/demo_broker_failure.sh                                # kafka3, 15 секунд
ROLE=leader   DOWN_SECONDS=20 ./scripts/demo_broker_failure.sh  # гасить лидера кворума
ROLE=follower DOWN_SECONDS=20 ./scripts/demo_broker_failure.sh  # гасить фолловера
BROKER=kafka2 DOWN_SECONDS=10 ./scripts/demo_broker_failure.sh  # конкретный брокер
```
Скрипт гасит брокер, ждёт реакции метрик, возвращает его и печатает до/во время/после:
```
[до отказа]             kafka_brokers=3  under-replicated=0   quorum-leader=kafka2
[во время отказа]       kafka_brokers=2  under-replicated=56  quorum-leader=kafka1  ← перевыборы
[после восстановления]  kafka_brokers=3  under-replicated=0   quorum-leader=kafka1
```

### 2. Масштабирование консьюмера (на ходу через compose)
```bash
# Добавить реплику: 2 → 3 консьюмера
docker compose --profile clients up -d --scale consumer=3
# Убрать реплику: 3 → 2 консьюмера
docker compose --profile clients up -d --scale consumer=2
# Отказ конкретной реплики (симуляция)
./scripts/demo_consumer_failure.sh                              # вся группа consumer, 15s
CONSUMER=consumer-2 DOWN_SECONDS=30 ./scripts/demo_consumer_failure.sh  # одна реплика
```
Каждая реплика получает уникальный `CLIENT_ID` (hostname контейнера).

### 3. Логи агрегированных сообщений от консьюмера
```bash
docker compose logs -f consumer
# или конкретную реплику:
docker logs -f otirv_lr-consumer-1
```
Ожидаем периодически:
```
AGGREGATES processed=... bad=0 gaps=0 duplicates=0
  sensor-01 count=18 mean=17.473 last_seq=18 last_ts=...
  sensor-02 count=19 mean=52.053 last_seq=19 last_ts=...
  ...
```

### 4. Логи продюсера — корректное завершение (flush без потерь)
```bash
docker compose stop producer
docker compose logs producer --tail 5
```
Ожидаем в логе:
```
signal SIGTERM received, stopping...
flushing buffer before shutdown...
shutdown complete: produced=960 delivered=960 failed=0 unflushed=0
```
`unflushed=0` — ни одно сообщение не потеряно при закрытии.

### 5. Статус KRaft — кто лидер каких партиций
```bash
# Лидер кворума контроллеров (мозг кластера)
docker compose exec -T kafka1 /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-controller kafka1:9093 describe --status | grep -E 'LeaderId|CurrentVoters'
# Лидеры партиций (руки кластера)
docker compose exec -T kafka1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka1:9092 --describe --topic sensor-readings
```
Ожидаем: у каждой партиции `Leader` — один брокер, `Replicas` и `Isr` — по 3.
Лидеры партиций распределены между разными брокерами.

### 5b. Какой датчик в какой партиции (key → partition mapping)
```bash
docker compose exec -T kafka1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka1:9092 --topic sensor-readings \
  --from-beginning --max-messages 12 --timeout-ms 5000 \
  --formatter-property print.key=true --formatter-property print.partition=true
```
Вывод показывает `ключ: JSON` и номер партиции. Пример:
```
sensor-03: {"sensor_id":"sensor-03","timestamp":"...","value":45.123,"seq":1}	2
sensor-03: {"sensor_id":"sensor-03","timestamp":"...","value":44.891,"seq":2}	2
sensor-01: {"sensor_id":"sensor-01","timestamp":"...","value":67.234,"seq":1}	0
sensor-05: {"sensor_id":"sensor-05","timestamp":"...","value":23.456,"seq":1}	4
```
Каждый датчик (ключ) **всегда** попадает в одну и ту же партицию — это гарантирует
сохранение порядка событий внутри датчика. Консьюмер с `--from-beginning` читает
с начала топика, `--max-messages 12` ограничивает вывод, `--timeout-ms 5000` —
прекращает чтение через 5 секунд.

### 6. Поток сообщений прямо с брокера (console consumer)
```bash
# Поток с ключом и партицией (live, без --from-beginning)
docker compose exec -T kafka1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka1:9092 --topic sensor-readings \
  --formatter-property print.key=true --formatter-property print.partition=true
# С начала топика, ограничив число сообщений
docker compose exec -T kafka1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka1:9092 --topic sensor-readings --from-beginning \
  --max-messages 12 --formatter-property print.key=true --formatter-property print.partition=true
```
Вывод: `ключ: {"sensor_id": "...", "timestamp": "...", "value": ..., "seq": ...}` —
видно, что события одного датчика всегда в одной партиции (порядок сохраняется).
Остановка — Ctrl+C.

### 7. Логи, показывающие cooperative-sticky (кооперативный rebalance)
```bash
# Запустить rebalance: добавить/убрать реплику
docker compose --profile clients up -d --scale consumer=3
# Смотреть логи в момент rebalance
docker logs otirv_lr-consumer-1 2>&1 | grep -aE 'on_assign|on_revoke' | tail -10
docker logs otirv_lr-consumer-2 2>&1 | grep -aE 'on_assign|on_revoke' | tail -10
```
Ожидаем: партиции передаются **не все разом**, а по группам:
```
on_revoke: закоммичено перед отзывом партиций: sensor-readings[0], [1], [2]
on_assign: получены партиции:
on_revoke: закоммичено перед отзывом партиций: sensor-readings[3], [4], [5]
on_assign: получены партиции: sensor-readings[0], [2], [4]
```
Это и есть `cooperative-sticky` — в отличие от eager, где при rebalance все
консьюмеры отписываются от всех партиций сразу (stop-the-world).


## Milestone 2 — Топик с репликацией

### Создать топик sensor-readings (6 партиций, RF=3, minISR=2)
```bash
./kafka/topics.sh
```

### Посмотреть лидеров партиций и ISR
```bash
docker compose exec -T kafka1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka1:9092 --describe --topic sensor-readings
```
Ожидаем у каждой партиции: `Leader` — один брокер, `Replicas` и `Isr` — по 3 брокера.
Лидеры распределены между разными брокерами.

### Записать и прочитать тестовое сообщение
```bash
# запись (ввод, затем Ctrl+D)
docker compose exec -T kafka1 /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka1:9092 --topic sensor-readings
```
```bash
# чтение с начала
docker compose exec -T kafka1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka1:9092 --topic sensor-readings --from-beginning --timeout-ms 5000
```

### Убедиться, что реплики физически лежат на всех 3 брокерах
```bash
docker compose exec -T kafka1 /opt/kafka/bin/kafka-log-dirs.sh \
  --bootstrap-server kafka1:9092 --describe --topic-list sensor-readings
```
Ожидаем: у брокеров 1, 2, 3 в `partitions` присутствуют все партиции `sensor-readings-*`.

## Milestone 3 — Продюсер

Продюсер в контейнере (профиль `clients`), публикует показания 6 датчиков.
Ключ = `sensor_id`, значение = JSON `{sensor_id, timestamp, value, seq}`.

### Собрать образ клиента
```bash
docker compose --profile clients build
```

### Запустить продюсер
```bash
docker compose --profile clients up -d producer
docker compose logs -f producer      # поток логов продюсера
```

### Прочитать сообщения с ключом и партицией
```bash
docker compose exec -T kafka1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka1:9092 --topic sensor-readings --from-beginning \
  --max-messages 12 --formatter-property print.key=true --formatter-property print.partition=true
```
Ожидаем: ключ — `sensor-XX`, значение — JSON с меткой времени, значением и id.
Все события одного датчика всегда в одной партиции (порядок сохраняется).

### Корректное закрытие (flush буфера без потерь)
Команды и ожидаемый лог — в разделе [Сводка: главные демонстрационные команды](#сводка-главные-демонстрационные-команды).

### Масштабирование продюсера (два экземпляра на непересекающихся наборах)
Наборы датчиков у инстансов НЕ должны пересекаться: иначе события одного датчика
перемешаются, а счётчик `seq` продублируется (у каждого процесса свой счётчик).
```bash
# Первый экземпляр — датчики 01..03 (через переменные окружения compose)
SENSORS="sensor-01,sensor-02,sensor-03" CLIENT_ID=sensor-producer-1 \
  docker compose --profile clients up -d --no-deps producer
```
```bash
# Второй экземпляр — датчики 04..06, запускается отдельным разовым контейнером
docker compose --profile clients run --rm -d \
  -e SENSORS="sensor-04,sensor-05,sensor-06" \
  -e CLIENT_ID=sensor-producer-2 producer
```
Два продюсера пишут параллельно; ключи по-прежнему детерминированно ложатся в партиции.

## Milestone 4 — Консьюмер: агрегация и ручной коммит

Консьюмер в группе `sensor-aggregator`: десериализует JSON, считает по каждому
датчику **среднее значение и количество событий** (running mean), коммитит оффсеты
вручную **после обработки** каждого сообщения (`enable.auto.commit=False`).

### Запустить консьюмер и продюсер (поток сообщений и агрегаты)
Логи агрегатов — в разделе [Сводка: главные демонстрационные команды](#сводка-главные-демонстрационные-команды).
```bash
docker compose --profile clients up -d consumer
docker compose --profile clients up -d producer
```

### Проверить коммит оффсетов и лаг группы
```bash
docker compose exec -T kafka1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka1:9092 --describe --group sensor-aggregator
```
Ожидаем: `LAG=0` по всем партициям, `CONSUMER-ID` заполнен.

### Проверить, что остановка консьюмера не теряет сообщения
```bash
docker compose stop consumer
sleep 10
docker compose exec -T kafka1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka1:9092 --describe --group sensor-aggregator
docker compose --profile clients up -d consumer	
sleep 5
# после перезапуска консьюмер дочитывает накопленное, LAG снова 0
```

### Корректное закрытие консьюмера (commit + close)
```bash
docker compose stop consumer
docker compose logs consumer --tail 5
```
Ожидаем: `signal SIGTERM` → `on_revoke: закоммичено...` → `FINAL ... gaps=0 duplicates=0`
→ `shutdown complete`.

## Milestone 5 — Масштабирование консьюмера

Консьюмеры в группе `sensor-aggregator` масштабируются **напрямую через compose**
(`--scale consumer=N`), при каждом изменении состава Kafka запускает **rebalance**.
Все команды — в разделе [Сводка: главные демонстрационные команды](#сводка-главные-демонстрационные-команды).

## Milestone 6 — Мониторинг

Четыре сервиса поднимаются вместе с кластером:

| Сервис | Порт | Что делает |
|---|---|---|
| kafka-exporter | 9308 | опрашивает брокеров, отдаёт метрики в формате Prometheus |
| Prometheus | 9090 | собирает метрики с exporter, хранит временные ряды |
| Grafana | 3000 | визуализация (datasource и дашборд провижинятся, admin/admin) |
| Kafbat UI | 8080 | веб-морда: топики, сообщения, группы, лаг |

### Запустить весь стек (кластер + мониторинг)
```bash
docker compose up -d
docker compose ps
```

### Проверить метрики exporter
```bash
curl -s http://localhost:9308/metrics | grep -E '^kafka_brokers |^kafka_topic_partition_under_replicated_partition'
```
Ожидаем: `kafka_brokers 3`, under-replicated = 0 (кластер здоров).

### Проверить scrape target в Prometheus
```bash
curl -s http://localhost:9090/api/v1/targets
```
Ожидаем: target `kafka-exporter` в состоянии `up`.

### Запросить метрику через Prometheus
```bash
curl -s 'http://localhost:9090/api/v1/query?query=kafka_brokers'
curl -s 'http://localhost:9090/api/v1/query?query=sum(kafka_consumergroup_lag)'
```

### Проверить Grafana и её datasource
```bash
curl -s http://localhost:3000/api/health
curl -s http://localhost:3000/api/datasources/uid/prometheus/health -u admin:admin
```
Ожидаем: `"status": "OK"`, `"message": "Successfully queried the Prometheus API."`.
Дашборд доступен в UI: http://localhost:3000 → **Kafka Overview**
(панели: brokers, under-replicated partitions, messages in rate, consumer group lag).

### Проверить Kafbat UI
```bash
curl -s http://localhost:8080/api/clusters
```
Ожидаем: кластер `local`, `"status": "online"`, `brokerCount: 3`.
UI: http://localhost:8080

### Отказ брокера — симуляция
Команды и параметры — в разделе [Сводка: главные демонстрационные команды](#сводка-главные-демонстрационные-команды).
Скрипт `scripts/demo_broker_failure.sh` гасит брокер, ждёт реакции метрик, возвращает
и печатает до/во время/после (`kafka_brokers`, `under-replicated`, `quorum-leader`).

