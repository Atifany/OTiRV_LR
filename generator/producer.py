"""Генератор потока событий: пять датчиков температуры.

Каждые INTERVAL секунд публикует по одному событию от каждого датчика
(по умолчанию 0.2 с -> ~25 событий/с). Ключ = sensor_id, значение = JSON.

Надёжность записи: acks=all + идемпотентность -> сообщение подтверждено
всеми in-sync репликами (minISR=2) и не дублируется при ретраях.
"""
import argparse
import logging
import os
import signal
import sys
import time

from confluent_kafka import Producer

from common import build_sensors, encode

log = logging.getLogger("generator")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Генератор событий датчиков температуры")
    p.add_argument(
        "--bootstrap",
        default=os.getenv("BOOTSTRAP_SERVERS", "kafka-1:9092,kafka-2:9092,kafka-3:9092"),
    )
    p.add_argument("--topic", default=os.getenv("TOPIC", "events"))
    # SENSORS: "5" -> sensor-1..sensor-5, либо список "sensor-1,sensor-2".
    p.add_argument("--sensors", default=os.getenv("SENSORS", "5"))
    p.add_argument(
        "--interval",
        type=float,
        default=float(os.getenv("INTERVAL", "0.2")),
        help="пауза между пачками событий (сек)",
    )
    p.add_argument("--client-id", default=os.getenv("CLIENT_ID", "generator"))
    p.add_argument(
        "--stats-every",
        type=float,
        default=float(os.getenv("STATS_EVERY", "5.0")),
        help="периодичность печати счётчиков (сек)",
    )
    return p.parse_args()


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    args = parse_args()

    producer = Producer(
        {
            "bootstrap.servers": args.bootstrap,
            "client.id": args.client_id,
            # Подтверждение от лидера и всех in-sync реплик (minISR=2).
            "acks": "all",
            "enable.idempotence": True,
            "retries": 10,
            "linger.ms": 10,
            "compression.type": "lz4",
        }
    )

    stats = {"sent": 0, "delivered": 0, "failed": 0}
    state = {"stop": False}

    def delivery_report(err, msg) -> None:
        if err is not None:
            stats["failed"] += 1
            if err.fatal():
                log.error("FATAL delivery error: %s", err)
                state["stop"] = True
            else:
                log.warning("delivery failed (retriable): %s", err)
            return
        stats["delivered"] += 1
        log.debug(
            "delivered key=%s partition=%s offset=%s",
            msg.key().decode(),
            msg.partition(),
            msg.offset(),
        )

    def handle_signal(signum, _frame) -> None:
        log.info("signal %s received, stopping...", signal.Signals(signum).name)
        state["stop"] = True

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    sensors = build_sensors(args.sensors)
    log.info(
        "generator started: bootstrap=%s topic=%s sensors=%s interval=%.2fs",
        args.bootstrap,
        args.topic,
        [s.sensor_id for s in sensors],
        args.interval,
    )

    last_stats = time.monotonic()
    try:
        while not state["stop"]:
            for sensor in sensors:
                event = sensor.reading()
                key = sensor.sensor_id.encode("utf-8")
                value = encode(event)
                # produce бросает BufferError, если локальная очередь переполнена:
                # ждём, пока librdkafka отправит накопленное.
                while True:
                    try:
                        producer.produce(
                            args.topic, key=key, value=value, on_delivery=delivery_report
                        )
                        break
                    except BufferError:
                        producer.poll(0.5)
                stats["sent"] += 1
            # poll обслуживает колбэки доставки и служебные события.
            producer.poll(0)

            now = time.monotonic()
            if now - last_stats >= args.stats_every:
                # pending = sent - delivered - failed: сообщения, которые уже
                # приняты в локальный буфер, но ещё не подтверждены брокером.
                # Если Kafka недоступна, sent растёт, а delivered стоит на нуле —
                # именно pending показывает, что поток на самом деле не доставляется
                # (failed при этом равен нулю: колбэк с ошибкой ещё не вызывался).
                pending = stats["sent"] - stats["delivered"] - stats["failed"]
                log.info(
                    "stats: sent=%d delivered=%d failed=%d pending=%d",
                    stats["sent"],
                    stats["delivered"],
                    stats["failed"],
                    pending,
                )
                if pending and stats["delivered"] == 0:
                    log.warning(
                        "нет подтверждений от брокера: %d сообщений в буфере, "
                        "проверьте доступность Kafka и кворум",
                        pending,
                    )
                last_stats = now

            time.sleep(args.interval)
    finally:
        # Дописываем буфер: без потерь при остановке по SIGTERM.
        log.info("flushing buffer before shutdown...")
        remaining = producer.flush(5.0)
        log.info(
            "shutdown complete: sent=%d delivered=%d failed=%d unflushed=%d",
            stats["sent"],
            stats["delivered"],
            stats["failed"],
            remaining,
        )

    return 0 if stats["failed"] == 0 and remaining == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
