# ОТиРВ ЛР6 — самовосстановление, валидация событий и наблюдаемость пайплайна

диаграмма структуры:
![alt text](imgs/image.png)

Система мониторинга условного серверного зала. Генератор публикует показания пяти
датчиков температуры в Kafka, обработчик валидирует события, считает агрегаты и
пишет их в PostgreSQL; невалидные события уходят в DLQ.

> **Статус:** готовы кластер KRaft, генератор, инъектор poison, приёмник и обработчик
> (валидация → дедупликация → агрегаты → DLQ, ретраи с backoff), а также
> наблюдаемость: `kafka-exporter` + Prometheus + Grafana с панелью consumer lag и
> пятью правилами алертов. Остались хаос-тесты с протоколами.

## Схема пайплайна

```
  generator  (5 датчиков, событие каждые 0.2 с -> ~25 соб/с)
  poison     (запуск по требованию: 14 невалидных кейсов)
        │
        │  ключ = sensor_id  ->  все события датчика в одной партиции
        ▼
  ┌──────────────────────────────────────────────────────────┐
  │Kafka KRaft, 3 combined-узла: kafka-1 / kafka-2 / kafka-3 │
  │                                                          │
  │  events   3 партиции · RF=3 · min.insync.replicas=2      │
  └──────────────────────────────────────────────────────────┘
        │
        ▼
  processor   (consumer group: processor, ручной коммит после записи)
        │                    │
        │ валидное событие   │ невалидное: reason, offset, attempts
        ▼                    ▼
  sink (PostgreSQL)     events.dlq   3 партиции · RF=3 · minISR=2
```

### Топики

| Топик | Партиций | RF | min.insync.replicas | Назначение |
|---|---|---|---|---|
| `events` | 3 | 3 | 2 | поток событий от генератора и poison |
| `events.dlq` | 3 | 3 | 2 | невалидные события с контекстом |

Топики создаёт сервис `kafka-init` (идемпотентно, `--if-not-exists`) после того, как
все три брокера станут healthy. Автосоздание топиков выключено
(`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`), чтобы никто не создал топик с RF=1.

### Семантика доставки

**Целевая семантика: at-least-once в Kafka + идемпотентный приёмник ⇒
эффективно exactly-once в приёмнике.**

Обоснование:

1. **Продюсер** — `acks=all` + `enable.idempotence=true`. Сообщение подтверждено
   лидером и всеми in-sync репликами (minISR=2), повторы при ретраях не создают
   дублей в топике.
2. **Консьюмер** — at-least-once: оффсет коммитится **после** успешной записи в
   приёмник. Падение обработчика приводит к повторной обработке, но не к потере.
3. **Приёмник** — дедупликация по `event_id` (`PRIMARY KEY` + `ON CONFLICT DO
   NOTHING`). Повторная доставка не создаёт дублей.

Именно это разрешено заданием: дубли доставки допустимы, дубли **в приёмнике** — нет.
Транзакционная семантика Kafka (read-process-write) дала бы exactly-once и в Kafka,
но она сложнее, требует транзакционного приёмника и не покрывает DLQ. Связка
«at-least-once + идемпотентная запись» проще и устойчивее к падениям.

## Структура проекта

```
docker-compose.yml          кластер KRaft, kafka-init, generator, poison, sink, processor
.env                        CLUSTER_ID, образ Kafka, доступы к Postgres
CHAOS.md                    протоколы хаос-тестов и учётная таблица
scripts/
  chaos1.sh                 хаос-тест 1 (SIGKILL процессора) одной командой
  chaos2.sh                 хаос-тест 2 (отказ приёмника) одной командой
  chaos3.sh                 хаос-тест 3 (отказ брокера) одной командой
  chaos4.sh                 хаос-тест 4 (poison) одной командой
  snapshot.sh               снимок состояния пайплайна
  wait_lag.sh               дождаться, пока lag вернётся к нулю
generator/
  Dockerfile                образ генератора и poison (общий)
  requirements.txt          confluent-kafka==2.6.1
  common.py                 схема события, симулятор датчика, кодирование
  producer.py               генератор потока: 5 датчиков, ~25 соб/с
  poison.py                 инъектор невалидных событий (14 кейсов)
processor/
  Dockerfile                образ обработчика
  requirements.txt          confluent-kafka + psycopg (PostgreSQL)
  validation.py             8 правил валидности, чистые функции над bytes
  processor.py              consume -> validate -> dedup -> sink, агрегаты, DLQ
sink/
  init.sql                  схема приёмника (processed_events, sensor_aggregates, view)
monitoring/
  prometheus/prometheus.yml цели скрейпа (kafka-exporter)
  prometheus/alerts.yml     правила алертов по consumer lag
  grafana/provisioning/     datasource Prometheus + автозагрузка дашбордов
  grafana/dashboards/       kafka-lag.json — дашборд «consumer lag»
```

## Быстрый старт

```bash
docker compose up -d --build
docker compose ps
```

Ожидаем: `kafka-1/2/3` — `healthy`, `sink` — `healthy`, `generator` и `processor` —
`Up`, `kafka-init` — `Exited (0)`, `kafka-exporter`/`prometheus`/`grafana` — `Up`.

Интерфейсы:

| Что | Адрес | Доступ |
|---|---|---|
| Grafana | http://localhost:3000 | анонимно (Viewer), либо `admin` / `admin` |
| Prometheus | http://localhost:9090 | без авторизации |
| kafka-exporter | http://localhost:9308/metrics | сырые метрики |

## Проверка скелета

### Кворум KRaft и лидеры партиций
```bash
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-controller kafka-1:9083 describe --status

docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:9092 --describe --topic events
```
Ожидаем: `LeaderId` заполнен, 3 voters; у `events` три партиции с `RF=3`,
`Isr: 1,2,3` и `min.insync.replicas=2`, лидеры распределены по брокерам.

### Поток событий и распределение по партициям
```bash
docker compose logs -f generator

docker compose exec -T kafka-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-1:9092 --topic events --from-beginning \
  --max-messages 10 --timeout-ms 8000 \
  --formatter-property print.key=true --formatter-property print.partition=true
```
Ожидаем: `stats: sent=... delivered=... failed=0` каждые 5 секунд; в выводе
консьюмера ключ `sensor-N` всегда в одной и той же партиции.

### Оффсеты (сколько событий записано)
```bash
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server kafka-1:9092 --topic events
```

### Инъекция «ядовитых» сообщений
```bash
docker compose run --rm poison                                   # все 14 кейсов
docker compose run --rm poison python -u poison.py --list        # список кейсов
docker compose run --rm poison python -u poison.py --repeat 3    # 3 раунда
docker compose run --rm poison python -u poison.py --only broken_json,bad_event_id
```
Каждый кейс пишется с ключом `poison-<имя>` — по нему в DLQ видно, какое правило
сработало. Обработчик обязан отправить их в `events.dlq` и продолжить обработку
валидного потока.

### Приёмник
```bash
docker compose exec -T sink psql -U pipeline -d pipeline -c '\dt'
docker compose exec -T sink psql -U pipeline -d pipeline \
  -c 'select count(*) from processed_events'
```

## Обработчик processor

Сервис `processor` — консьюмер группы `processor`, читает `events` и для каждого
сообщения выполняет фиксированную последовательность:

1. **Валидация** (`processor/validation.py`) — 8 правил из таблицы ниже.
2. **Невалидное событие** → публикация в `events.dlq` с контекстом и коммит оффсета.
   Поток валидных событий при этом не останавливается.
3. **Валидное событие** → `INSERT ... ON CONFLICT (event_id) DO NOTHING` в
   `processed_events`. Новая строка → `processed += 1`, конфликт → `duplicates += 1`
   (дубль подавлен, в приёмнике остаётся одна запись).
4. **Коммит оффсета** — только после успешной записи в приёмник или в DLQ
   (`enable.auto.commit=false`, коммит вручную, в `on_revoke` — тоже).

Раз в 5 секунд пересчитывает агрегаты и делает upsert в `sensor_aggregates`.
Агрегаты считаются **по бакетам времени события** (event-time): бакет — это окно
5 с, выровненное по сетке epoch, и он определяется только полем `ts` события.
Поэтому повторный пересчёт обновляет ту же строку (идемпотентность), а поздние
данные попадают в свой исторический бакет, а не теряются.

### Логи обработчика
```bash
docker compose logs -f processor
```
Ожидаем каждые 5 секунд:
```
AGGREGATES buckets=2 range=[15:20:10 .. 15:20:20] samples_by_sensor=sensor-1(n=32) ...
stats: consumed=... processed=... duplicates=0 dlq=0 errors=0 db_retries=0
```
При инъекции poison появляются строки `DLQ p=<партиция> o=<оффсет> key=poison-... reason=...`.
При догоне backlog после простоя в логе видно большой диапазон, например
`buckets=12 range=[15:21:40 .. 15:22:40]` — это и есть заполнение «дыры».

### Агрегаты в приёмнике
```bash
# бакеты по 5 секунд (event-time)
docker compose exec -T sink psql -U pipeline -d pipeline -c "
  select sensor_id, bucket_start, samples, round(mean::numeric,2) mean
  from sensor_aggregates order by bucket_start desc, sensor_id limit 10"

# скользящее окно 30 секунд — view поверх шести последних бакетов
docker compose exec -T sink psql -U pipeline -d pipeline \
  -c "select * from sensor_window_30s order by sensor_id"
```
В бакете ожидаем ~25 событий (5 датчиков × 5 событий/с × 5 с), в окне — ~150.

### Проверить, что бакеты не разошлись с событиями
```bash
docker compose exec -T sink psql -U pipeline -d pipeline -c "
with bounds as (
  select to_timestamp(floor(extract(epoch from now() - interval '4 minutes')/5)*5) lo,
         to_timestamp(floor(extract(epoch from now())/5)*5) hi),
ev as (select to_timestamp(floor(extract(epoch from event_ts)/5)*5) b, count(*) c
       from processed_events, bounds
       where event_ts >= bounds.lo and event_ts < bounds.hi group by 1),
agg as (select bucket_start b, sum(samples) s from sensor_aggregates group by bucket_start)
select count(*) buckets,
       count(*) filter (where ev.c <> coalesce(agg.s,0)) bad_buckets,
       coalesce(sum(ev.c - coalesce(agg.s,0)),0) total_diff
from ev left join agg using (b)"
```
Ожидаем `bad_buckets = 0` и `total_diff = 0`.

### Посмотреть DLQ с контекстом
```bash
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-1:9092 --topic events.dlq --from-beginning \
  --timeout-ms 5000 --formatter-property print.key=true
```
Формат записи:
```json
{"reason":"value_out_of_range: 1150.0","source_topic":"events","partition":2,
 "offset":3685,"attempts":0,"key":"poison-value_out_of_range_high",
 "raw":"{...исходное сообщение...}","raw_truncated":false,
 "received_at":"2026-12-11T10:24:32.514Z","processor":"processor"}
```
`reason` — какое правило нарушено, `partition`/`offset` — где лежало исходное
сообщение, `attempts` — сколько раз пытались обработать (для невалидных всегда 0:
ретраить бессмысленно), `raw` — исходный payload (обрезан до 2000 символов).

### Проверить идемпотентность (дубль подавляется)
Отправим одно и то же событие дважды — с одинаковым `event_id`:
```bash
TS=$(date -u +"%Y-%m-%dT%H:%M:%S.000Z"); EID=$(python3 -c "import uuid;print(uuid.uuid4())")
EV="{\"event_id\":\"$EID\",\"sensor_id\":\"sensor-1\",\"seq\":999999,\"ts\":\"$TS\",\"value\":21.5}"
printf '%s\n%s\n' "$EV" "$EV" | docker compose exec -T kafka-1 \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka-1:9092 --topic events
sleep 5
docker compose logs processor | grep -E 'duplicate suppressed|stats:' | tail -2
docker compose exec -T sink psql -U pipeline -d pipeline \
  -c "select count(*) from processed_events where event_id='$EID'"
```
Ожидаем: в логе `duplicates=1`, в БД ровно `1` строка — второе сообщение
подавлено, а не записано повторно.

## Ретраи и DLQ

**Невалидные события** не ретраятся: это перманентная ошибка, повтор её не исправит.
Они сразу уходят в `events.dlq` с причиной и исходной позицией.

**Транзиентные ошибки приёмника** (обрыв соединения, таймаут, рестарт Postgres)
обрабатываются так:

- до **3 попыток** записи с экспоненциальной задержкой `0.2 → 0.4 → 0.8 с`;
- соединение пересоздаётся перед следующей попыткой;
- если все 3 попытки провалились — процесс завершается с кодом 1, **оффсет не
  коммитится**; политика `restart: unless-stopped` поднимает контейнер снова,
  и событие перечитывается с последнего закоммиченного оффсета.

Это осознанная альтернатива бесконечным ретраям: «остановиться и дождаться
перезапуска» проще и не теряет данные, потому что источник истины — Kafka.

Проверка поведения:
```bash
docker compose stop sink          # приёмник пропал
docker compose logs -f processor  # sink error (attempt 1/3), (2/3), FATAL -> restart
docker compose start sink         # приёмник вернулся
docker compose logs -f processor  # снова AGGREGATES и stats, lag -> 0
```

## Надёжность: ретраи, рестарт и итоговая семантика

Политики применяются на **разных связях** — и это разные уровни отказа.

| Связь | Ошибка | Политика | Где |
|---|---|---|---|
| generator → Kafka | брокер недоступен, лидер сменился | ретраи librdkafka: `retries=10`, `acks=all`, идемпотентность | `generator/producer.py:62` |
| generator → Kafka | переполнен локальный буфер | `BufferError` → `poll(0.5)` в цикле, без потери | `generator/producer.py:126` |
| generator → Kafka | фатальная ошибка доставки | остановка цикла → `flush(10)` → exit 1 → рестарт | `delivery_report` |
| processor → Kafka (DLQ) | брокер недоступен | ретраи librdkafka + `flush(5)`; при неудаче — FATAL | `DlqPublisher.publish` |
| processor → PostgreSQL | обрыв соединения, таймаут | **3 попытки**, backoff `0.2 → 0.4 → 0.8` с, пересоздание соединения | `Sink._run_with_retry` |
| processor → PostgreSQL | приёмник не поднимается на старте | до 30 попыток раз в секунду | `Sink.connect_with_retry` |
| processor → PostgreSQL | все 3 попытки исчерпаны | exit 1, **оффсет не коммитится** → рестарт контейнера | `FatalPipelineError` |
| контейнеры | любое падение процесса | `restart: unless-stopped` | `docker-compose.yml` |

**Когда что применяется.** Ретраи — для транзиентных ошибок, которые сами
рассасываются за секунды: смена лидера партиции, короткая пауза на рестарте
брокера, сетевой всплеск. Рестарт контейнера — когда процесс не может работать
дальше в текущем состоянии (приёмник недоступен дольше ~1 секунды после трёх
попыток). Перманентная ошибка валидности не ретраится вообще: она уйдёт в DLQ
сразу, потому что повтор её не исправит.

**Важная деталь — запрет коммита в аварийном состоянии.** `consumer.close()`
триггерит `on_revoke`, а он коммитит оффсеты. Если бы коммит произошёл после
FATAL, необработанное сообщение было бы пропущено после перезапуска — семантика
тихо превратилась бы в at-most-once. Поэтому в аварийном пути коммит запрещён:

```python
if state["fatal"]:
    log.warning("on_revoke: коммит пропущен (аварийное состояние) ...")
    return
```

### Итоговая семантика

**At-least-once на всём пути + идемпотентный приёмник = effectively-once в
`processed_events`.** Ни одно валидное событие не теряется, дубли подавляются.

```
producer  --retries=10, acks=all-->  Kafka      : at-least-once (без дублей в топике
                                                   благодаря идемпотентности)
Kafka     --commit после записи-->   processor  : at-least-once (дубли возможны
                                                   после FATAL и рестарта)
processor --ON CONFLICT DO NOTHING-->  sink     : effectively-once
```

Дубли после рестарта не просто возможны — это нормальная часть схемы, и они
видны в счётчике `duplicates`. Проверка отсутствия дублей в приёмнике:

```bash
docker compose exec -T sink psql -U pipeline -d pipeline -c "
  select count(*) as rows, count(distinct event_id) as unique_ids
  from processed_events"
```
Ожидаем: `rows = unique_ids`.

### Что будет, если Kafka недоступна, а генератор работает

Проверено отдельным контейнером с заведомо недоступным брокером:

```bash
docker run --rm --network otirv_lr_default \
  -e BOOTSTRAP_SERVERS=nokafka:9092 otirv_lr-generator python -u producer.py
```

Поведение:

- `produce()` **не падает**: сообщение принимается в локальный буфер librdkafka;
- `sent` растёт, `delivered` стоит на нуле, `pending` растёт — это и есть число
  сообщений, которые ещё не подтверждены;
- `failed=0`, потому что колбэк с ошибкой не вызывается: ошибка ещё не финальная,
  librdkafka продолжает попытки (`retries=10`);
- в лог идёт предупреждение `нет подтверждений от брокера: N сообщений в буфере`;
- буфер ограничен `queue.buffering.max.messages` (по умолчанию 100 000). Когда он
  заполнится, `produce()` начнёт бросать `BufferError`, генератор будет ждать в
  `poll(0.5)` — то есть **остановится и перестанет генерировать**, а не потеряет
  данные молча;
- при остановке `flush(5.0)` вернёт число неотправленных, оно печатается как
  `unflushed=N`, и процесс завершится с кодом 1.

То есть без Kafka генератор не теряет сообщения незаметно: он либо ждёт, либо
честно сообщает, сколько не ушло. Но помните: генератор — **источник**, а не
очередь. То, что не удалось отправить до `flush`, для системы просто не
существовало.

## Правила валидности события

Событие валидно, только если выполнены **все** правила:

| # | Правило | Кейс poison, который его нарушает |
|---|---|---|
| 1 | payload — синтаксически корректный JSON | `broken_json` |
| 2 | payload — JSON-**объект** (не массив/строка) | `not_object` |
| 3 | есть все поля `event_id, sensor_id, seq, ts, value` | `missing_value`, `missing_event_id` |
| 4 | `event_id` — строка-UUID | `bad_event_id` |
| 5 | `sensor_id` ∈ {`sensor-1` … `sensor-5`} | `unknown_sensor` |
| 6 | `seq` — целое число ≥ 1 | `seq_wrong_type`, `seq_zero` |
| 7 | `ts` — ISO-8601 UTC, не позже «сейчас + 5 мин» | `bad_timestamp`, `future_timestamp` |
| 8 | `value` — число (не `bool`) в диапазоне 0…150 | `value_wrong_type`, `value_null`, `value_out_of_range_high`, `value_out_of_range_low` |

Невалидное событие не попадает в приёмник — только в `events.dlq` с контекстом:
причина, исходные `partition`/`offset`, число попыток.

## Схема приёмника

```sql
processed_events(event_id uuid PRIMARY KEY, sensor_id, seq, event_ts,
                 value, kafka_partition, kafka_offset, processed_at)

sensor_aggregates(sensor_id, bucket_start, bucket_end,
                  samples, mean, min_value, max_value, updated_at,
                  PRIMARY KEY (sensor_id, bucket_start))

sensor_window_30s  -- VIEW: скользящее окно 30 с поверх бакетов
```

- `processed_events` — журнал обработанных событий; `event_id` уникален, поэтому
  `count(*)` = число уникальных обработанных событий, а `ON CONFLICT DO NOTHING`
  подавляет дубли.
- `sensor_aggregates` — агрегаты по **бакетам времени события** (5 с). Ключ
  `(sensor_id, bucket_start)` делает пересчёт идемпотентным: `ON CONFLICT DO UPDATE`
  обновляет ту же строку.
- `sensor_window_30s` — представление, которое склеивает шесть последних бакетов в
  окно 30 с; среднее считается взвешенным по `samples`.

### Почему бакеты по event-time, а не окно по времени обработки

Раньше окно считалось от `now()`, и после простоя процессора события, прочитанные
из backlog, имели `event_ts` старше 30 секунд — они попадали в `processed_events`,
но **ни в одно окно агрегатов**. В `sensor_aggregates` оставалась дыра за период
простоя.

Теперь бакет определяется только полем `ts` события, поэтому запоздавшее событие
доливается в свой исторический бакет. Проверено крашем: `docker compose kill
processor`, 45 секунд простоя, `docker compose start processor` → в логе
`AGGREGATES buckets=12 range=[15:21:40 .. 15:22:40]`, бакеты за период простоя
заполнены полностью (по 5 датчиков, ~125 событий в бакете), дыр — 0.

## Наблюдаемость: consumer lag

Стек: `kafka-exporter` (читает метаданные Kafka и оффсеты групп) →
`prometheus` (скрейп раз в 5 с) → `grafana` (дашборд, автопровижининг).

### Что такое consumer lag

```
lag = log_end_offset − committed_offset
```

- **`log_end_offset` (LEO)** — «конец журнала» партиции: сколько всего сообщений в
  неё записано. Растёт, когда генератор пишет.
- **`committed_offset`** — последний оффсет, который группа `processor` явно
  зафиксировала. Растёт, когда процессор обработал сообщение и закоммитил.

**Lag — это долг обработчика перед потоком**: сколько сообщений уже лежит в Kafka,
но ещё не обработано этой группой. Это не «ошибки» и не «очередь в памяти» — это
разница двух оффсетов, которую можно посмотреть в любой момент.

Три важных следствия, которые нужно понимать, прежде чем смотреть на график:

1. **Lag — метрика группы, а не процесса.** Он существует, даже если процессор
   полностью остановлен: LEO продолжает расти, committed стоит. Именно поэтому
   lag — лучший индикатор «поток не обрабатывается».
2. **Ненулевой lag сам по себе — норма.** При живом потоке lag почти всегда чуть
   больше нуля: между записью в Kafka и коммитом всегда есть задержка. Опасен не
   факт lag, а его **устойчивый рост**.
3. **Lag не показывает, сколько сообщений потеряно.** Он не различает «ещё не
   обработано» и «обработано, но не закоммичено». Для потерь нужен другой
   индикатор — сверка `count(*)` в `processed_events` с суммой оффсетов.

Форма графика говорит о причине:

| Картина | Что происходит |
|---|---|
| lag ≈ 0, колеблется у нуля | норма: обработчик успевает за потоком |
| lag растёт линейно | обработчик медленнее генератора (или упал) |
| lag стоит на месте и не падает | процессор жив, но не обрабатывает (ждёт sink, нет кворума) |
| lag равен 0, но `members = 0` | группа пуста, а новых сообщений нет — «тихая» авария |

### Метрики, которые отдаёт kafka-exporter

| Метрика | Смысл |
|---|---|
| `kafka_consumergroup_lag{consumergroup,topic,partition}` | **главная**: lag по партиции |
| `kafka_consumergroup_current_offset` | закоммиченный оффсет группы |
| `kafka_topic_partition_current_offset` | LEO — конец журнала партиции |
| `kafka_consumergroup_members` | число живых консьюмеров в группе |
| `kafka_topic_partition_under_replicated_partition` | партиции с неполным ISR |
| `kafka_topic_partitions`, `kafka_brokers` | топология кластера |

Проверить сырые метрики:
```bash
curl -s http://localhost:9308/metrics | grep kafka_consumergroup_lag
```

Запросы Prometheus:
```bash
# суммарный lag группы
curl -s --get http://localhost:9090/api/v1/query \
  --data-urlencode 'query=sum(kafka_consumergroup_lag{consumergroup="processor",topic="events"})'

# lag по партициям
curl -s --get http://localhost:9090/api/v1/query \
  --data-urlencode 'query=kafka_consumergroup_lag{consumergroup="processor",topic="events"}'
```

### Дашборд Grafana

`monitoring/grafana/dashboards/kafka-lag.json`, открывается по
http://localhost:3000/d/kafka-lag — провижинится автоматически при старте.

| Панель | Что показывает |
|---|---|
| Consumer lag (всего) | сумма по партициям; зелёный → жёлтый (>100) → красный (>500) |
| Участников в группе | `members`; 0 — поток никто не читает |
| Under-replicated партиции events | состояние репликации топика |
| Скорость потока в events | сколько сообщений/с пишется в топик |
| Consumer lag по партициям | lag каждой партиции отдельно — видно перекос |
| Конец журнала против закоммиченного оффсета | LEO и committed; **вертикальный разрыв = lag** |
| Скорость записи и скорость обработки | если запись выше обработки — lag будет расти |
| Оффсет в DLQ | сколько всего ушло в `events.dlq` |
| Активные алерты | таблица `ALERTS{alertstate="firing"}` |

Панель «Конец журнала против закоммиченного оффсета» — самая наглядная для защиты:
видно, что lag не вычисляется из воздуха, а является ровно расстоянием между двумя
линиями.

### Правила алертов

`monitoring/prometheus/alerts.yml`:

| Алерт | Условие | Важность | О чём говорит |
|---|---|---|---|
| `ConsumerLagHigh` | `sum(lag) > 500` 15 с | warning | обработчик отстаёт: ~20 с задержки при 25 соб/с |
| `ConsumerLagStuck` | `lag > 0` и `deriv(...) >= 0` 1 мин | critical | lag не убывает — процессор стоит |
| `ProcessorGroupEmpty` | `members == 0` 30 с | critical | партиции никто не держит |
| `TopicUnderReplicated` | `under_replicated > 0` 30 с | warning | неполный ISR, риск при отказе брокера |
| `KafkaExporterDown` | `up{job="kafka-exporter"} == 0` 30 с | critical | слепая зона: метрик нет |

`ConsumerLagStuck` — не «lag большой», а «lag не уменьшается». Это принципиально
разные ситуации: большой, но падающий lag — обработчик догоняет; ровный lag —
обработчик не работает. Второе опаснее и не лечится ожиданием.

Посмотреть состояние алертов:
```bash
curl -s http://localhost:9090/api/v1/alerts | python3 -m json.tool
# или в UI: http://localhost:9090/alerts
```

### Проверка: lag растёт и алерты срабатывают

```bash
docker compose stop processor            # обработчик остановлен
sleep 60
curl -s --get http://localhost:9090/api/v1/query \
  --data-urlencode 'query=sum(kafka_consumergroup_lag{consumergroup="processor",topic="events"})'
docker compose start processor           # обработчик вернулся
```

Замерено на этом стенде:

| Момент | Суммарный lag | Алерты |
|---|---|---|
| процессор остановлен, +60 с | 1404 | `ConsumerLagHigh` firing, `ProcessorGroupEmpty` firing, `ConsumerLagStuck` pending |
| остановлен, +110 с | 2974 | все три в `firing` |
| через 45 с после старта | **0** | алертов нет |

То есть lag сначала растёт линейно (~25 сообщений/с — ровно скорость генератора),
потом процессор догоняет backlog и lag возвращается к нулю. На графике это
характерный «горб».

## Параметры надёжности кластера

Сохранены из скелета задания:

```yaml
KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
KAFKA_DEFAULT_REPLICATION_FACTOR: 3
KAFKA_MIN_INSYNC_REPLICAS: 2
KAFKA_NUM_PARTITIONS: 3
KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
CLUSTER_ID: "5L6g3nShT-eMCtK--X86sw"
```

Добавлено к скелету (не меняя параметры надёжности):

- `restart: unless-stopped` у брокеров, генератора, обработчика и сервисов
  наблюдаемости — самовосстановление;
- `healthcheck` + `depends_on: condition: service_healthy` — порядок старта;
- `KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE=false` — не выбирать лидером отставшую реплику;
- `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false` + `kafka-init` — явные топики с RF=3.

## Дальше по заданию

- [x] `processor`: валидация → дедупликация → запись в приёмник → агрегаты;
- [x] ретраи (до 3, экспоненциальный backoff) и запись в `events.dlq` с контекстом;
- [x] `kafka-exporter` + Prometheus + Grafana, панель consumer-lag и правило алерта;
- [ ] три хаос-сценария (kill processor, restart kafka-n, poison) с протоколами
      и учётной таблицей: отправлено / уникально обработано / потеряно /
      подавлено дубликатов / в DLQ.
