"""Консьюмер показаний датчиков с агрегацией по ключу.

- Группа sensor-aggregator, enable.auto.commit=False.
- Ручной commit() ПОСЛЕ обработки батча (at-least-once, без потерь).
- Running mean/count по sensor_id: среднее и число событий по каждому датчику.
- on_revoke: коммит перед потерей партиции при rebalance.
- Пропуск битого JSON (обработка ошибок десериализации).
- Корректное закрытие по SIGINT/SIGTERM: commit -> close().
"""
import argparse
import json
import logging
import os
import signal
import socket
import time
from collections import defaultdict

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from common import now_iso

log = logging.getLogger("consumer")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Sensor readings consumer (aggregator)")
    p.add_argument(
        "--bootstrap",
        default=os.getenv("KAFKA_BOOTSTRAP", "kafka1:9092,kafka2:9092,kafka3:9092"),
    )
    p.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "sensor-readings"))
    p.add_argument("--group", default=os.getenv("GROUP_ID", "sensor-aggregator"))
    p.add_argument(
        "--batch",
        type=int,
        default=int(os.getenv("BATCH_SIZE", "500")),
        help="максимум сообщений на один consume-батч",
    )
    p.add_argument(
        "--print-every",
        type=float,
        default=float(os.getenv("PRINT_EVERY", "5.0")),
        help="периодичность печати агрегатов (сек)",
    )
    # CLIENT_ID по умолчанию = hostname контейнера: уникален для каждой реплики
    # при масштабировании через docker compose --scale consumer=N.
    p.add_argument("--client-id", default=os.getenv("CLIENT_ID") or socket.gethostname())
    return p.parse_args()


class Aggregator:
    """Running mean/count по sensor_id: sum, count, last_ts, last_seq, gaps."""

    def __init__(self) -> None:
        self.stats = defaultdict(lambda: {"sum": 0.0, "count": 0, "last_ts": None, "last_seq": 0})
        self.bad = 0
        self.gaps = 0
        self.duplicates = 0

    def update(self, sensor_id: str, value: float, seq: int, ts: str) -> None:
        st = self.stats[sensor_id]
        st["sum"] += value
        st["count"] += 1
        st["last_ts"] = ts
        # seq должен увеличиваться на 1: ищем пропуски и дубли.
        # last_seq == 0 — база не задана (первый раз или после rebalance):
        # принимаем текущий seq за точку отсчёта, разрыв не считаем.
        if st["last_seq"] == 0:
            st["last_seq"] = seq
            return
        expected = st["last_seq"] + 1
        if seq == st["last_seq"]:
            self.duplicates += 1
        elif seq > expected:
            self.gaps += seq - expected
        st["last_seq"] = seq

    def reset_seq_baseline(self) -> None:
        """Сбросить базу seq (при rebalance), сохранив sum/count/mean.

        Партиция могла обрабатываться другим инстансом группы, поэтому разрыв
        seq на передаче владения — не потеря данных, а смена потребителя.
        """
        for st in self.stats.values():
            st["last_seq"] = 0

    def mean(self, sensor_id: str) -> float:
        st = self.stats[sensor_id]
        return st["sum"] / st["count"] if st["count"] else 0.0

    def snapshot(self) -> list[dict]:
        rows = []
        for sid in sorted(self.stats):
            st = self.stats[sid]
            rows.append(
                {
                    "sensor_id": sid,
                    "count": st["count"],
                    "mean": round(self.mean(sid), 3),
                    "last_ts": st["last_ts"],
                    "last_seq": st["last_seq"],
                }
            )
        return rows


def _safe_commit(consumer: Consumer, message=None) -> None:
    """Коммит с подавлением ожидаемых ошибок (нет оффсета / идёт rebalance).

    В confluent-kafka commit() бросает KafkaException, а не KafkaError:
    код ошибки лежит в exc.args[0] (объект KafkaError).
    Если передан message — коммитим позицию именно этого сообщения.
    """
    try:
        if message is None:
            consumer.commit(asynchronous=False)
        else:
            consumer.commit(message=message, asynchronous=False)
    except KafkaException as exc:
        err = exc.args[0] if exc.args else None
        if isinstance(err, KafkaError) and err.code() in (
            KafkaError._NO_OFFSET,
            KafkaError._REVOKE_PARTITIONS,
            KafkaError._STATE,
        ):
            log.debug("commit skipped: %s", err)
        else:
            log.warning("commit failed: %s", exc)
    except KafkaError as exc:
        # На случай, если ошибка придёт напрямую как KafkaError.
        if exc.code() in (KafkaError._NO_OFFSET, KafkaError._REVOKE_PARTITIONS, KafkaError._STATE):
            log.debug("commit skipped: %s", exc)
        else:
            log.warning("commit failed: %s", exc)


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    args = parse_args()

    consumer = Consumer(
        {
            "bootstrap.servers": args.bootstrap,
            "group.id": args.group,
            "client.id": args.client_id,
            "auto.offset.reset": "earliest",
            # Ручной коммит после обработки — требование задания.
            "enable.auto.commit": False,
            # Мягкий rebalance: отбираем только свои партиции.
            "partition.assignment.strategy": "cooperative-sticky",
            # Держим время обработки батча в рамках max.poll.interval.ms.
            "max.poll.interval.ms": 300000,
        }
    )

    state = {"stop": False}

    def handle_signal(signum, _frame) -> None:
        log.info("signal %s received, stopping...", signal.Signals(signum).name)
        state["stop"] = True

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    agg = Aggregator()

    def on_assign(consumer: Consumer, partitions: list[TopicPartition]) -> None:
        parts = [f"{tp.topic}[{tp.partition}]" for tp in partitions]
        log.info("on_assign: получены партиции: %s", ", ".join(parts))
        # При смене владения партициями сбрасываем базу seq: разрыв в seq
        # на границе rebalance — не потеря, а обработка другим инстансом.
        agg.reset_seq_baseline()

    def on_revoke(consumer: Consumer, partitions: list[TopicPartition]) -> None:
        # Перед потерей партиции — коммитим текущие позиции (иначе перечитаем).
        _safe_commit(consumer)
        parts = [f"{tp.topic}[{tp.partition}]" for tp in partitions]
        log.info("on_revoke: закоммичено перед отзывом партиций: %s", ", ".join(parts))

    # Колбэки rebalance передаются в subscribe(), а не в конструктор Consumer.
    consumer.subscribe([args.topic], on_assign=on_assign, on_revoke=on_revoke)
    log.info(
        "consumer started: bootstrap=%s topic=%s group=%s batch=%d",
        args.bootstrap,
        args.topic,
        args.group,
        args.batch,
    )

    last_print = time.monotonic()
    total = 0

    try:
        while not state["stop"]:
            # consume(1) даёт нам управление чаще; батч собираем вручную.
            msg = consumer.poll(1.0)
            if msg is None:
                # Периодический вывод агрегатов, даже когда сообщений нет.
                if time.monotonic() - last_print >= args.print_every:
                    _print_aggregates(agg, total)
                    last_print = time.monotonic()
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                log.error("consumer error: %s", msg.error())
                if msg.error().fatal():
                    break
                continue

            # Десериализация + обработка одного сообщения.
            try:
                if msg.key() is None:
                    raise ValueError("message has no key")
                sensor_id = msg.key().decode("utf-8")
                payload = json.loads(msg.value().decode("utf-8"))
                # Пропускаем сообщения без нужных полей (битый/чужой JSON).
                value = float(payload["value"])
                seq = int(payload["seq"])
                ts = payload["timestamp"]
            except (UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
                agg.bad += 1
                log.warning("skip malformed message partition=%s offset=%s: %s", msg.partition(), msg.offset(), exc)
                # Коммитим позицию даже для пропущенного сообщения.
                _safe_commit(consumer, message=msg)
                continue

            agg.update(sensor_id, value, seq, ts)
            total += 1

            # Коммит ПОСЛЕ обработки — при падении перечитаем, но не потеряем.
            _safe_commit(consumer, message=msg)

            if time.monotonic() - last_print >= args.print_every:
                _print_aggregates(agg, total)
                last_print = time.monotonic()
    finally:
        # Перед закрытием — финальный коммит и отписка от группы.
        _safe_commit(consumer)
        consumer.close()
        _print_aggregates(agg, total, final=True)
        log.info(
            "shutdown complete: processed=%d bad=%d gaps=%d duplicates=%d",
            total,
            agg.bad,
            agg.gaps,
            agg.duplicates,
        )

    return 0


def _print_aggregates(agg: Aggregator, total: int, final: bool = False) -> None:
    rows = agg.snapshot()
    tag = "FINAL" if final else "AGGREGATES"
    log.info("%s processed=%d bad=%d gaps=%d duplicates=%d", tag, total, agg.bad, agg.gaps, agg.duplicates)
    for r in rows:
        log.info(
            "  %s count=%d mean=%.3f last_seq=%d last_ts=%s",
            r["sensor_id"],
            r["count"],
            r["mean"],
            r["last_seq"],
            r["last_ts"],
        )


if __name__ == "__main__":
    raise SystemExit(main())
