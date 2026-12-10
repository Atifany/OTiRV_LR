"""Продюсер показаний датчиков.

- Публикует события в топик: ключ = sensor_id, value = JSON.
- acks=all + идемпотентность: надёжная запись во все реплики без дублей.
- Delivery callback логирует ошибки отправки (retriable / fatal).
- Корректное закрытие по SIGINT/SIGTERM: flush() -> close().
- Масштабируется запуском нескольких экземпляров (разные наборы датчиков).
"""
import argparse
import logging
import os
import signal
import sys
import time

from confluent_kafka import Producer

from common import build_sensors, encode_reading

log = logging.getLogger("producer")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Sensor readings producer")
    p.add_argument(
        "--bootstrap",
        default=os.getenv("KAFKA_BOOTSTRAP", "kafka1:9092,kafka2:9092,kafka3:9092"),
    )
    p.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "sensor-readings"))
    # SENSORS: "6" -> шесть датчиков sensor-01..06, либо список "sensor-01,sensor-02".
    p.add_argument("--sensors", default=os.getenv("SENSORS", "6"))
    p.add_argument(
        "--interval",
        type=float,
        default=float(os.getenv("INTERVAL", "0.5")),
        help="пауза между пачками показаний (сек)",
    )
    p.add_argument("--client-id", default=os.getenv("CLIENT_ID", "sensor-producer"))
    return p.parse_args()


def parse_sensors(spec: str):
    spec = spec.strip()
    if spec.isdigit():
        return build_sensors(int(spec))
    return build_sensors([s.strip() for s in spec.split(",") if s.strip()])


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
            # Надёжность: подтверждение от лидера + всех реплик (minISR=2).
            "acks": "all",
            "enable.idempotence": True,
            "retries": 10,
            "linger.ms": 20,
            "compression.type": "lz4",
        }
    )

    # Счётчики и флаг остановки (мутабельные в замыканиях).
    stats = {"delivered": 0, "failed": 0}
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

    sensors = parse_sensors(args.sensors)
    log.info(
        "producer started: bootstrap=%s topic=%s sensors=%s interval=%.2fs",
        args.bootstrap,
        args.topic,
        [s.sensor_id for s in sensors],
        args.interval,
    )

    sent = 0
    try:
        while not state["stop"]:
            for sensor in sensors:
                reading = sensor.reading()
                key = sensor.sensor_id.encode("utf-8")
                value = encode_reading(reading)
                # produce может бросить BufferError при переполненном буфере.
                while True:
                    try:
                        producer.produce(
                            args.topic, key=key, value=value, on_delivery=delivery_report
                        )
                        break
                    except BufferError:
                        producer.poll(0.5)
                producer.poll(0)
                sent += 1
            time.sleep(args.interval)
    finally:
        # Дописываем буфер и закрываем соединение — без потери сообщений.
        # У Producer в confluent-kafka нет close(): закрытие = flush() + освобождение объекта.
        log.info("flushing buffer before shutdown...")
        remaining = producer.flush(10.0)
        log.info(
            "shutdown complete: produced=%d delivered=%d failed=%d unflushed=%d",
            sent,
            stats["delivered"],
            stats["failed"],
            remaining,
        )

    return 0 if stats["failed"] == 0 and remaining == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
