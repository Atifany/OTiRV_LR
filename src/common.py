"""Общие утилиты: схема события датчика и генератор показаний.

Событие (value топика) — JSON:
    {"sensor_id": "...", "timestamp": "ISO8601 UTC", "value": float, "seq": int}

Ключ сообщения — sensor_id (см. producer.py), поэтому все события одного
датчика попадают в одну партицию и идут в порядке записи.
"""
import json
import random
from datetime import datetime, timezone


def now_iso() -> str:
    """Текущее время в ISO-8601 с миллисекундами и суффиксом Z (UTC)."""
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


class Sensor:
    """Симулятор одного датчика: случайное блуждание вокруг базового уровня."""

    def __init__(self, sensor_id: str) -> None:
        self.sensor_id = sensor_id
        self.base = random.uniform(10.0, 90.0)
        self.seq = 0

    def reading(self) -> dict:
        self.seq += 1
        # Небольшой дрейф базового уровня + шум вокруг него.
        self.base += random.uniform(-1.0, 1.0)
        value = round(self.base + random.uniform(-3.0, 3.0), 3)
        return {
            "sensor_id": self.sensor_id,
            "timestamp": now_iso(),
            "value": value,
            "seq": self.seq,
        }


def build_sensors(spec) -> list[Sensor]:
    """spec: int (количество) -> sensor-01..sensor-N, либо список id."""
    if isinstance(spec, int):
        ids = [f"sensor-{i:02d}" for i in range(1, spec + 1)]
    else:
        ids = list(spec)
    return [Sensor(sid) for sid in ids]


def encode_reading(reading: dict) -> bytes:
    """Компактная JSON-сериализация события в UTF-8."""
    return json.dumps(reading, separators=(",", ":")).encode("utf-8")
