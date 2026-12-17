"""Валидация события из топика events.

Модуль намеренно не зависит ни от Kafka, ни от БД: только чистые функции
над bytes. Это позволяет проверять правила тестами и переиспользовать их
в poison-генераторе.

Правила (сформулированы в README, порядок проверки совпадает с таблицей):

    1. payload — синтаксически корректный JSON;
    2. payload — JSON-объект (не массив, не строка, не число);
    3. присутствуют все обязательные поля event_id, sensor_id, seq, ts, value;
    4. event_id — строка с UUID;
    5. sensor_id — один из известных датчиков (sensor-1..sensor-5);
    6. seq — целое число (не bool) >= 1;
    7. ts — ISO-8601, не позже «сейчас + 5 минут»;
    8. value — число (не bool) в диапазоне 0..150.

Любое нарушение -> событие невалидно и уходит в events.dlq с указанием
причины. Валидное событие возвращается как нормализованный dict.
"""
import json
import math
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

SENSOR_IDS = [f"sensor-{i}" for i in range(1, 6)]
REQUIRED_FIELDS = ("event_id", "sensor_id", "seq", "ts", "value")

VALUE_MIN = 0.0
VALUE_MAX = 150.0

# Насколько событие может «уходить в будущее» — защита от мусорных меток времени.
MAX_FUTURE_SKEW = timedelta(minutes=5)


@dataclass(frozen=True)
class ValidationResult:
    """Результат проверки: либо валидное событие, либо причина отказа."""

    ok: bool
    event: dict | None = None
    reason: str | None = None


def _fail(reason: str) -> ValidationResult:
    return ValidationResult(ok=False, reason=reason)


def _parse_ts(raw) -> datetime | None:
    """ISO-8601 -> aware datetime в UTC. None, если строку разобрать нельзя."""
    if not isinstance(raw, str) or not raw.strip():
        return None
    text = raw.strip()
    # Python 3.11+ понимает суффикс Z, но оставим совместимость явно.
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def validate(raw: bytes) -> ValidationResult:
    """Проверить сырое значение сообщения по всем правилам."""
    # 1. Корректный JSON.
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return _fail(f"invalid_json: {exc.__class__.__name__}")

    # 2. Именно объект.
    if not isinstance(payload, dict):
        return _fail(f"not_object: {type(payload).__name__}")

    # 3. Обязательные поля.
    missing = [f for f in REQUIRED_FIELDS if f not in payload]
    if missing:
        return _fail(f"missing_fields: {','.join(missing)}")

    # 4. event_id — UUID.
    event_id = payload["event_id"]
    if not isinstance(event_id, str):
        return _fail(f"event_id_not_string: {type(event_id).__name__}")
    try:
        event_uuid = uuid.UUID(event_id)
    except (ValueError, AttributeError, TypeError):
        return _fail("event_id_not_uuid")

    # 5. sensor_id — из известного набора.
    sensor_id = payload["sensor_id"]
    if sensor_id not in SENSOR_IDS:
        return _fail(f"unknown_sensor: {sensor_id!r}")

    # 6. seq — целое >= 1 (bool в Python тоже int, поэтому отсекаем явно).
    seq = payload["seq"]
    if isinstance(seq, bool) or not isinstance(seq, int):
        return _fail(f"seq_not_int: {type(seq).__name__}")
    if seq < 1:
        return _fail(f"seq_out_of_range: {seq}")

    # 7. ts — ISO-8601 и не из будущего.
    event_ts = _parse_ts(payload["ts"])
    if event_ts is None:
        return _fail("ts_not_iso8601")
    if event_ts - datetime.now(timezone.utc) > MAX_FUTURE_SKEW:
        return _fail("ts_in_future")

    # 8. value — конечное число в диапазоне (bool отсекаем явно).
    value = payload["value"]
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return _fail(f"value_not_number: {type(value).__name__}")
    if not math.isfinite(value):
        return _fail("value_not_finite")
    if not (VALUE_MIN <= value <= VALUE_MAX):
        return _fail(f"value_out_of_range: {value}")

    # Нормализуем: event_id в канонической форме, value как float.
    return ValidationResult(
        ok=True,
        event={
            "event_id": str(event_uuid),
            "sensor_id": sensor_id,
            "seq": seq,
            "ts": event_ts,
            "value": float(value),
        },
    )
