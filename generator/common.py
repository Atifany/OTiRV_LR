"""Общая схема события и генератор показаний датчиков.

Событие (JSON в топике events) — ровно пять обязательных полей:

    {
      "event_id": "3f1c...-uuid4",       # сквозной идентификатор события
      "sensor_id": "sensor-1",           # один из пяти датчиков
      "seq": 42,                         # порядковый номер события датчика, >= 1
      "ts": "2026-12-11T10:00:00.000Z",  # время измерения, ISO-8601 UTC
      "value": 23.417                    # температура, 0..150 °C
    }

Ключ сообщения — sensor_id: все события одного датчика попадают в одну
партицию и идут в порядке записи (важно для скользящего окна агрегации).
"""
import json
import random
import uuid
from datetime import datetime, timezone

TOPIC_EVENTS = "events"
TOPIC_DLQ = "events.dlq"

# Пять датчиков температуры серверного зала.
SENSOR_IDS = [f"sensor-{i}" for i in range(1, 6)]

# Допустимый диапазон температуры (°C). Выход за границы — невалидное событие.
VALUE_MIN = 0.0
VALUE_MAX = 150.0


def now_iso() -> str:
    """Текущее время в ISO-8601 с миллисекундами и суффиксом Z (UTC)."""
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def new_event_id() -> str:
    return str(uuid.uuid4())


class Sensor:
    """Симулятор датчика: колебания вокруг целевой температуры серверного зала.

    Важно: базовый уровень обязан возвращаться к целевому (mean reversion).
    Чистое случайное блуждание за десятки тысяч шагов уходит за пределы
    допустимого диапазона value, и тогда генератор сам начинает производить
    невалидные события.
    """

    # Рабочий диапазон «серверного зала»: заметно уже допустимого 0..150,
    # чтобы даже крайние выбросы оставались валидными.
    TARGET_MIN = 18.0
    TARGET_MAX = 32.0
    BASE_MIN = 5.0
    BASE_MAX = 45.0

    def __init__(self, sensor_id: str) -> None:
        self.sensor_id = sensor_id
        self.target = random.uniform(self.TARGET_MIN, self.TARGET_MAX)
        self.base = self.target
        self.seq = 0

    def reading(self) -> dict:
        self.seq += 1
        # Возврат к целевому уровню + шум вокруг него.
        self.base += 0.05 * (self.target - self.base) + random.uniform(-0.3, 0.3)
        self.base = min(max(self.base, self.BASE_MIN), self.BASE_MAX)
        value = self.base + random.uniform(-1.0, 1.0)
        value = round(min(max(value, VALUE_MIN), VALUE_MAX), 3)
        return {
            "event_id": new_event_id(),
            "sensor_id": self.sensor_id,
            "seq": self.seq,
            "ts": now_iso(),
            "value": value,
        }


def build_sensors(spec: str) -> list[Sensor]:
    """spec: число датчиков ("5") или список id через запятую."""
    spec = spec.strip()
    if spec.isdigit():
        ids = SENSOR_IDS[: int(spec)]
    else:
        ids = [s.strip() for s in spec.split(",") if s.strip()]
    return [Sensor(sid) for sid in ids]


def encode(event: dict) -> bytes:
    """Компактная JSON-сериализация события в UTF-8."""
    return json.dumps(event, separators=(",", ":")).encode("utf-8")
