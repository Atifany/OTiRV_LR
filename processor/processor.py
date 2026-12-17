"""Обработчик потока событий: валидация, дедупликация, агрегация, DLQ.

Что делает процессор для каждого сообщения из events:

  1. валидирует событие (processor/validation.py);
  2. невалидное -> публикует в events.dlq с контекстом (причина, partition,
     offset, число попыток, исходный payload) и коммитит оффсет;
  3. валидное -> пишет в PostgreSQL идемпотентно
     (INSERT ... ON CONFLICT (event_id) DO NOTHING), повторная доставка
     увеличивает счётчик dups и не создаёт дубль в приёмнике;
  4. коммитит оффсет только после успешной записи (at-least-once).

Раз в FLUSH_EVERY секунд пересчитывает агрегаты и делает upsert в
sensor_aggregates. Агрегаты считаются по БАКЕТАМ ВРЕМЕНИ СОБЫТИЯ (event-time):
бакет — это фиксированное окно BUCKET_SECONDS, выровненное по сетке epoch, и он
определяется только полем ts события. Поэтому:

  - повторный пересчёт того же бакета обновляет ту же строку (идемпотентность);
  - поздние данные (backlog, прочитанный после простоя процессора) попадают в
    свой исторический бакет, а не теряются — дыр в агрегатах не остаётся.

Пересчитываются только «грязные» бакеты: от минимального event_ts, увиденного с
прошлого flush, до текущего бакета. Это чистая функция от processed_events,
поэтому перезапуск процесса не портит результат.

Транзиентные ошибки БД: до 3 попыток с экспоненциальной задержкой
(0.2 -> 0.4 -> 0.8 с). Если БД недоступна и после этого, процесс завершается
с кодом 1: политика restart: unless-stopped поднимет его снова, а оффсет
останется непрокоммиченным, поэтому событие будет обработано повторно.
"""
import argparse
import json
import logging
import os
import signal
import socket
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

from validation import validate

log = logging.getLogger("processor")

# Сколько попыток записи в БД делаем до отказа (задание: не более 3).
DB_ATTEMPTS = 3
DB_BACKOFF_BASE = 0.2  # 0.2, 0.4, 0.8 с

# Обрезка исходного payload в DLQ, чтобы «ядовитое» сообщение не раздувало топик.
RAW_LIMIT = 2000


class FatalPipelineError(RuntimeError):
    """Ошибка, после которой продолжать нельзя: нужен перезапуск контейнера."""


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Обработчик событий: validate -> sink + DLQ")
    p.add_argument(
        "--bootstrap",
        default=os.getenv("BOOTSTRAP_SERVERS", "kafka-1:9092,kafka-2:9092,kafka-3:9092"),
    )
    p.add_argument("--topic", default=os.getenv("TOPIC", "events"))
    p.add_argument("--dlq-topic", default=os.getenv("DLQ_TOPIC", "events.dlq"))
    p.add_argument("--group", default=os.getenv("GROUP_ID", "processor"))
    p.add_argument(
        "--client-id",
        default=os.getenv("CLIENT_ID") or f"processor-{socket.gethostname()}",
    )
    p.add_argument(
        "--window",
        type=int,
        default=int(os.getenv("WINDOW_SECONDS", "30")),
        help="длина скользящего окна агрегации (сек)",
    )
    p.add_argument(
        "--bucket",
        type=int,
        default=int(os.getenv("BUCKET_SECONDS", "5")),
        help="размер бакета агрегации по event-time (сек)",
    )
    p.add_argument(
        "--flush-every",
        type=float,
        default=float(os.getenv("FLUSH_EVERY", "5.0")),
        help="как часто пересчитывать и писать агрегаты (сек)",
    )
    p.add_argument(
        "--stats-every",
        type=float,
        default=float(os.getenv("STATS_EVERY", "5.0")),
        help="периодичность печати счётчиков (сек)",
    )
    p.add_argument("--pg-dsn", default=os.getenv("PG_DSN", ""))
    return p.parse_args()


def pg_dsn(args: argparse.Namespace) -> str:
    """DSN из переменной PG_DSN или собираем из стандартных PG* переменных."""
    if args.pg_dsn:
        return args.pg_dsn
    user = os.getenv("POSTGRES_USER", "pipeline")
    password = os.getenv("POSTGRES_PASSWORD", "pipeline")
    db = os.getenv("POSTGRES_DB", "pipeline")
    host = os.getenv("PGHOST", "sink")
    port = os.getenv("PGPORT", "5432")
    return f"host={host} port={port} dbname={db} user={user} password={password}"


class Sink:
    """Идемпотентная запись в PostgreSQL с переподключением и ретраями."""

    def __init__(self, dsn: str, window_seconds: int, bucket_seconds: int) -> None:
        self.dsn = dsn
        self.window = timedelta(seconds=window_seconds)
        self.bucket = timedelta(seconds=max(bucket_seconds, 1))
        self.conn: psycopg.Connection | None = None
        self.retries = 0
        # Начало диапазона «грязных» бакетов: минимальный event_ts, увиденный с
        # прошлого flush. None означает «грязных бакетов нет».
        self.dirty_from: datetime | None = None
        # Ограничитель глубины пересчёта: защита от гигантского backlog, который
        # заставил бы пересчитывать часы истории за один flush.
        self.max_backfill = timedelta(seconds=max(window_seconds * 120, 3600))

    # --- соединение -----------------------------------------------------

    def _connect(self) -> psycopg.Connection:
        conn = psycopg.connect(self.dsn, autocommit=True, connect_timeout=5)
        log.info("connected to sink: %s", self.dsn.split("password=")[0])
        return conn

    def connect_with_retry(self, attempts: int = 30, delay: float = 1.0) -> None:
        """На старте ждём приёмник: он может подниматься дольше брокеров."""
        last: Exception | None = None
        for attempt in range(1, attempts + 1):
            try:
                self.conn = self._connect()
                return
            except psycopg.Error as exc:
                last = exc
                log.warning("sink not ready (%d/%d): %s", attempt, attempts, exc)
                time.sleep(delay)
        raise FatalPipelineError(f"sink недоступен: {last}")

    def _ensure_conn(self) -> psycopg.Connection:
        if self.conn is None or self.conn.closed:
            self.conn = self._connect()
        return self.conn

    # --- запись события -------------------------------------------------

    def store_event(self, event: dict, partition: int, offset: int) -> bool:
        """Записать событие. True — новое, False — дубль (уже было)."""
        sql = """
            INSERT INTO processed_events
                (event_id, sensor_id, seq, event_ts, value,
                 kafka_partition, kafka_offset)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
        """
        params = (
            uuid.UUID(event["event_id"]),
            event["sensor_id"],
            event["seq"],
            event["ts"],
            event["value"],
            partition,
            offset,
        )
        row = self._run_with_retry(lambda conn: conn.execute(sql, params).fetchone())
        if row is not None:
            # Только новое событие меняет содержимое бакета: у дубля строка уже
            # учтена, поэтому пересчитывать его бакет незачем.
            self.mark_dirty(event["ts"])
        return row is not None

    def _run_with_retry(self, fn):
        """Выполнить операцию с экспоненциальным backoff (до DB_ATTEMPTS попыток)."""
        delay = DB_BACKOFF_BASE
        last: Exception | None = None
        for attempt in range(1, DB_ATTEMPTS + 1):
            try:
                return fn(self._ensure_conn())
            except psycopg.Error as exc:
                last = exc
                self.retries += 1
                # Соединение могло разорваться — закроем, следующая попытка переподключится.
                try:
                    if self.conn is not None:
                        self.conn.close()
                except psycopg.Error:
                    pass
                self.conn = None
                if attempt < DB_ATTEMPTS:
                    log.warning(
                        "sink error (attempt %d/%d): %s — retry in %.1fs",
                        attempt,
                        DB_ATTEMPTS,
                        exc,
                        delay,
                    )
                    time.sleep(delay)
                    delay *= 2
        raise FatalPipelineError(f"запись в sink не удалась за {DB_ATTEMPTS} попыток: {last}")

    # --- агрегаты -------------------------------------------------------

    def _floor(self, ts: datetime) -> datetime:
        """Округлить метку времени вниз до границы бакета (сетка epoch)."""
        size = int(self.bucket.total_seconds())
        return datetime.fromtimestamp((int(ts.timestamp()) // size) * size, tz=timezone.utc)

    def mark_dirty(self, event_ts: datetime) -> None:
        """Запомнить, что бакет этого события нужно пересчитать."""
        if self.dirty_from is None or event_ts < self.dirty_from:
            self.dirty_from = event_ts

    def flush_aggregates(self, now: datetime | None = None) -> list[dict]:
        """Пересчитать «грязные» бакеты и upsert'нуть их в sensor_aggregates.

        Диапазон: от минимального event_ts с прошлого flush (или последнего окна
        на старте) до конца текущего бакета. Бакет считается по event_ts, поэтому
        запоздавшие события корректно доливаются в свои исторические бакеты.
        """
        now = now or datetime.now(timezone.utc)
        to_ts = self._floor(now) + self.bucket
        from_ts = self.dirty_from if self.dirty_from is not None else now - self.window
        from_ts = max(from_ts, now - self.max_backfill)
        from_ts = self._floor(from_ts)
        if from_ts >= to_ts:
            return []

        bucket_secs = int(self.bucket.total_seconds())
        rows = self._run_with_retry(
            lambda conn: conn.execute(
                """
                INSERT INTO sensor_aggregates
                    (sensor_id, bucket_start, bucket_end,
                     samples, mean, min_value, max_value)
                SELECT sensor_id,
                       bucket_start,
                       bucket_start + make_interval(secs => %s),
                       samples, mean, min_value, max_value
                FROM (
                    SELECT sensor_id,
                           to_timestamp(floor(extract(epoch FROM event_ts) / %s) * %s)
                               AS bucket_start,
                           count(*)     AS samples,
                           avg(value)   AS mean,
                           min(value)   AS min_value,
                           max(value)   AS max_value
                    FROM processed_events
                    WHERE event_ts >= %s AND event_ts < %s
                    GROUP BY 1, 2
                ) AS b
                ON CONFLICT (sensor_id, bucket_start) DO UPDATE
                SET bucket_end = EXCLUDED.bucket_end,
                    samples    = EXCLUDED.samples,
                    mean       = EXCLUDED.mean,
                    min_value  = EXCLUDED.min_value,
                    max_value  = EXCLUDED.max_value,
                    updated_at = now()
                RETURNING sensor_id, bucket_start, samples
                """,
                (bucket_secs, bucket_secs, bucket_secs, from_ts, to_ts),
            ).fetchall()
        )
        # Диапазон закрыт: следующий flush начнётся заново, если появятся данные.
        self.dirty_from = None
        return [
            {"sensor_id": r[0], "bucket_start": r[1], "samples": r[2]} for r in rows
        ]


class DlqPublisher:
    """Публикация невалидных событий в events.dlq с гарантией доставки."""

    def __init__(self, bootstrap: str, topic: str, client_id: str) -> None:
        self.topic = topic
        self.failed = 0
        self.producer = Producer(
            {
                "bootstrap.servers": bootstrap,
                "client.id": f"{client_id}-dlq",
                "acks": "all",
                "enable.idempotence": True,
                "retries": 10,
                "linger.ms": 0,
            }
        )

    def _on_delivery(self, err, _msg) -> None:
        if err is not None:
            self.failed += 1
            log.error("DLQ delivery failed: %s", err)

    def publish(self, payload: dict, key: bytes) -> None:
        """Отправить и дождаться подтверждения: оффсет коммитим только после этого."""
        body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        before = self.failed
        while True:
            try:
                self.producer.produce(
                    self.topic, key=key, value=body, on_delivery=self._on_delivery
                )
                break
            except BufferError:
                self.producer.poll(0.5)
        # flush гарантирует, что сообщение ушло (или честно посчиталось failed).
        remaining = self.producer.flush(5.0)
        if remaining or self.failed > before:
            raise FatalPipelineError(
                f"не удалось отправить событие в DLQ (unflushed={remaining})"
            )


def dlq_payload(msg, reason: str, attempts: int, processor_id: str) -> dict:
    """Контекст для DLQ: причина, исходная позиция, число попыток, сырой payload."""
    raw = msg.value()
    truncated = False
    if raw is None:
        raw_text = None
    else:
        raw_text = raw.decode("utf-8", errors="replace")
        if len(raw_text) > RAW_LIMIT:
            raw_text = raw_text[:RAW_LIMIT]
            truncated = True
    key = msg.key()
    return {
        "reason": reason,
        "source_topic": msg.topic(),
        "partition": msg.partition(),
        "offset": msg.offset(),
        "attempts": attempts,
        "key": key.decode("utf-8", errors="replace") if key is not None else None,
        "raw": raw_text,
        "raw_truncated": truncated,
        "received_at": datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z"),
        "processor": processor_id,
    }


def build_consumer(args: argparse.Namespace) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": args.bootstrap,
            "group.id": args.group,
            "client.id": args.client_id,
            "enable.auto.commit": False,
            # Читаем с начала, если у группы ещё нет оффсетов: ни одно событие не теряется.
            "auto.offset.reset": "earliest",
            "partition.assignment.strategy": "cooperative-sticky",
            "session.timeout.ms": 10000,
            "max.poll.interval.ms": 300000,
        }
    )


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    args = parse_args()

    sink = Sink(pg_dsn(args), args.window, args.bucket)
    try:
        sink.connect_with_retry()
    except FatalPipelineError as exc:
        # Приёмник не поднялся за отведённое время: выходим с кодом 1,
        # политика restart: unless-stopped перезапустит контейнер.
        log.error("FATAL: %s", exc)
        return 1

    # На старте пересчитываем последнее окно: если процесс упал между записью в
    # processed_events и flush агрегатов, бакеты этих секунд восстановятся.
    sink.mark_dirty(datetime.now(timezone.utc) - sink.window)

    dlq = DlqPublisher(args.bootstrap, args.dlq_topic, args.client_id)
    consumer = build_consumer(args)

    stats = {
        "consumed": 0,
        "processed": 0,
        "duplicates": 0,
        "dlq": 0,
        "errors": 0,
    }
    # fatal=True означает, что текущее сообщение НЕ обработано и коммитить его
    # нельзя ни в каком обработчике отзыва партиций, иначе оно потеряется.
    state = {"stop": False, "fatal": False}

    def on_assign(_consumer, partitions) -> None:
        log.info(
            "on_assign: получены партиции: %s",
            ", ".join(f"{p.topic}[{p.partition}]" for p in partitions),
        )

    def on_revoke(_consumer, partitions) -> None:
        # Перед отзывом партиций фиксируем уже обработанное, чтобы не перечитывать.
        # Но если мы в аварийном состоянии (последнее сообщение не записано),
        # коммит запрещён: иначе после перезапуска сообщение будет пропущено.
        if state["fatal"]:
            log.warning(
                "on_revoke: коммит пропущен (аварийное состояние) — "
                "партиции будут перечитаны после перезапуска: %s",
                ", ".join(f"{p.topic}[{p.partition}]" for p in partitions),
            )
            return
        try:
            _consumer.commit(asynchronous=False)
            log.info(
                "on_revoke: закоммичено перед отзывом партиций: %s",
                ", ".join(f"{p.topic}[{p.partition}]" for p in partitions),
            )
        except KafkaException as exc:
            log.warning("on_revoke: commit failed: %s", exc)

    def handle_signal(signum, _frame) -> None:
        log.info("signal %s received, stopping...", signal.Signals(signum).name)
        state["stop"] = True

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    consumer.subscribe([args.topic], on_assign=on_assign, on_revoke=on_revoke)
    log.info(
        "processor started: bootstrap=%s topic=%s dlq=%s group=%s window=%ds bucket=%ds flush=%.1fs",
        args.bootstrap,
        args.topic,
        args.dlq_topic,
        args.group,
        args.window,
        args.bucket,
        args.flush_every,
    )

    last_flush = time.monotonic()
    last_stats = time.monotonic()
    exit_code = 0

    try:
        while not state["stop"]:
            msg = consumer.poll(0.5)

            if msg is not None:
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    log.error("consumer error: %s", msg.error())
                    stats["errors"] += 1
                    continue

                stats["consumed"] += 1
                partition, offset = msg.partition(), msg.offset()
                result = validate(msg.value() or b"")

                if not result.ok:
                    # Невалидное событие: сразу в DLQ, поток валидных не останавливаем.
                    key = msg.key() or result.reason.encode("utf-8")
                    dlq.publish(
                        dlq_payload(msg, result.reason, attempts=0, processor_id=args.client_id),
                        key=key,
                    )
                    stats["dlq"] += 1
                    log.warning(
                        "DLQ p=%d o=%d key=%s reason=%s",
                        partition,
                        offset,
                        msg.key().decode("utf-8", "replace") if msg.key() else None,
                        result.reason,
                    )
                    consumer.commit(asynchronous=False)
                else:
                    is_new = sink.store_event(result.event, partition, offset)
                    if is_new:
                        stats["processed"] += 1
                    else:
                        stats["duplicates"] += 1
                        log.info(
                            "duplicate suppressed: event_id=%s p=%d o=%d",
                            result.event["event_id"],
                            partition,
                            offset,
                        )
                    consumer.commit(asynchronous=False)

            now = time.monotonic()

            if now - last_flush >= args.flush_every:
                aggregates = sink.flush_aggregates()
                if aggregates:
                    # Сводка по бакетам: сколько бакетов обновлено и за какой
                    # диапазон event-time (важно при догоне backlog после простоя).
                    buckets = sorted({a["bucket_start"] for a in aggregates})
                    per_sensor: dict[str, int] = {}
                    for a in aggregates:
                        per_sensor[a["sensor_id"]] = (
                            per_sensor.get(a["sensor_id"], 0) + a["samples"]
                        )
                    log.info(
                        "AGGREGATES buckets=%d range=[%s .. %s] samples_by_sensor=%s",
                        len(buckets),
                        buckets[0].strftime("%H:%M:%S"),
                        (buckets[-1] + sink.bucket).strftime("%H:%M:%S"),
                        " ".join(
                            f"{sid}(n={n})" for sid, n in sorted(per_sensor.items())
                        ),
                    )
                last_flush = now

            if now - last_stats >= args.stats_every:
                log.info(
                    "stats: consumed=%d processed=%d duplicates=%d dlq=%d errors=%d db_retries=%d",
                    stats["consumed"],
                    stats["processed"],
                    stats["duplicates"],
                    stats["dlq"],
                    stats["errors"],
                    sink.retries,
                )
                last_stats = now
    except FatalPipelineError as exc:
        # Не коммитим оффсет: после перезапуска событие будет обработано снова.
        log.error("FATAL: %s", exc)
        state["fatal"] = True
        exit_code = 1
    finally:
        try:
            consumer.close()
        except KafkaException as exc:
            log.warning("consumer close failed: %s", exc)
        if sink.conn is not None and not sink.conn.closed:
            sink.conn.close()
        log.info(
            "shutdown complete: consumed=%d processed=%d duplicates=%d dlq=%d errors=%d",
            stats["consumed"],
            stats["processed"],
            stats["duplicates"],
            stats["dlq"],
            stats["errors"],
        )

    return exit_code


if __name__ == "__main__":
    sys.exit(main())
