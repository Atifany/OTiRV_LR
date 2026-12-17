"""Инъектор «ядовитых» сообщений.

Публикует в топик events набор заведомо невалидных событий — по одному
на каждое правило валидации обработчика. Запуск по требованию:

    docker compose run --rm poison
    docker compose run --rm poison python -u poison.py --repeat 3
    docker compose run --rm poison python -u poison.py --only broken_json,bad_event_id

Каждый кейс помечен ключом poison-<имя>, чтобы в DLQ было видно, какое
правило сработало. Обработчик обязан отправить все эти события в events.dlq
и продолжить обработку валидного потока.
"""
import argparse
import json
import logging
import os
import sys

from confluent_kafka import Producer

from common import SENSOR_IDS, VALUE_MAX, VALUE_MIN, new_event_id, now_iso

log = logging.getLogger("poison")


def _event(**overrides) -> dict:
    """Валидное событие-основа, у которого точечно ломается одно поле."""
    event = {
        "event_id": new_event_id(),
        "sensor_id": SENSOR_IDS[0],
        "seq": 1,
        "ts": now_iso(),
        "value": 23.5,
    }
    event.update(overrides)
    return event


def _without(field: str) -> dict:
    event = _event()
    event.pop(field, None)
    return event


# Каждый кейс нарушает ровно одно правило валидности обработчика.
# payload — либо bytes (сырой JSON), либо dict (сериализуется здесь).
CASES = {
    # 1. Синтаксис: невалидный JSON.
    "broken_json": b'{"sensor_id": "sensor-1", "value": 21.5',
    # 2. Тип: валидный JSON, но не объект.
    "not_object": b'[1, 2, 3]',
    # 3. Обязательные поля отсутствуют.
    "missing_value": _without("value"),
    "missing_event_id": _without("event_id"),
    # 4. event_id не является UUID.
    "bad_event_id": _event(event_id="not-a-uuid"),
    # 5. sensor_id вне известного набора.
    "unknown_sensor": _event(sensor_id="sensor-99"),
    # 6. seq: не целое и меньше единицы.
    "seq_wrong_type": _event(seq="one"),
    "seq_zero": _event(seq=0),
    # 7. ts: не дата и далеко в будущем.
    "bad_timestamp": _event(ts="yesterday"),
    "future_timestamp": _event(ts="2099-01-01T00:00:00.000Z"),
    # 8. value: не число, null, выход за диапазон.
    "value_wrong_type": _event(value="hot"),
    "value_null": _event(value=None),
    "value_out_of_range_high": _event(value=VALUE_MAX + 1000),
    "value_out_of_range_low": _event(value=VALUE_MIN - 100),
}


def build_payload(payload) -> bytes:
    if isinstance(payload, (bytes, bytearray)):
        return bytes(payload)
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Инъектор невалидных событий")
    p.add_argument(
        "--bootstrap",
        default=os.getenv("BOOTSTRAP_SERVERS", "kafka-1:9092,kafka-2:9092,kafka-3:9092"),
    )
    p.add_argument("--topic", default=os.getenv("TOPIC", "events"))
    p.add_argument("--client-id", default=os.getenv("CLIENT_ID", "poison"))
    p.add_argument(
        "--only",
        default="",
        help="список кейсов через запятую (по умолчанию — все)",
    )
    p.add_argument(
        "--repeat",
        type=int,
        default=1,
        help="сколько раз отправить весь набор кейсов",
    )
    p.add_argument("--dry-run", action="store_true", help="только напечатать payload'ы")
    p.add_argument("--list", action="store_true", help="напечатать имена кейсов и выйти")
    return p.parse_args()


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    args = parse_args()

    if args.list:
        for name in CASES:
            print(name)
        return 0

    selected = list(CASES)
    if args.only:
        wanted = [s.strip() for s in args.only.split(",") if s.strip()]
        unknown = [w for w in wanted if w not in CASES]
        if unknown:
            log.error("неизвестные кейсы: %s (доступны: %s)", unknown, ", ".join(CASES))
            return 2
        selected = wanted

    payloads = [(name, build_payload(CASES[name])) for name in selected]
    if args.dry_run:
        for name, raw in payloads:
            print(f"{name}: {raw.decode('utf-8', 'replace')}")
        return 0

    producer = Producer(
        {
            "bootstrap.servers": args.bootstrap,
            "client.id": args.client_id,
            "acks": "all",
            "enable.idempotence": True,
            "retries": 10,
        }
    )

    stats = {"sent": 0, "delivered": 0, "failed": 0}

    def delivery_report(err, msg) -> None:
        if err is not None:
            stats["failed"] += 1
            log.error("delivery failed key=%s: %s", msg.key(), err)
            return
        stats["delivered"] += 1
        log.info(
            "poison delivered case=%s partition=%s offset=%s",
            msg.key().decode(),
            msg.partition(),
            msg.offset(),
        )

    log.info(
        "poison started: bootstrap=%s topic=%s cases=%d repeat=%d",
        args.bootstrap,
        args.topic,
        len(payloads),
        args.repeat,
    )

    for round_no in range(1, args.repeat + 1):
        for name, raw in payloads:
            while True:
                try:
                    producer.produce(
                        args.topic,
                        key=f"poison-{name}".encode("utf-8"),
                        value=raw,
                        on_delivery=delivery_report,
                    )
                    break
                except BufferError:
                    producer.poll(0.5)
            stats["sent"] += 1
        producer.poll(0)
        log.info("round %d/%d queued", round_no, args.repeat)

    remaining = producer.flush(10.0)
    log.info(
        "poison complete: sent=%d delivered=%d failed=%d unflushed=%d",
        stats["sent"],
        stats["delivered"],
        stats["failed"],
        remaining,
    )
    return 0 if stats["failed"] == 0 and remaining == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
