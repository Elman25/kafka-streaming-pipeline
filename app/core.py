"""Pure logic: validation, windowing, lateness. No Kafka / DB imports."""
import json
import math
from dataclasses import dataclass

# student ID % 3 -> (window seconds, allowed lateness seconds)
PARAMS = {0: (30, 10), 1: (60, 30), 2: (120, 60)}
REQUIRED = ("event_id", "ts", "entity_id", "value")


class ValidationError(Exception):
    pass


@dataclass(frozen=True)
class Event:
    event_id: str
    ts: float
    entity_id: str
    value: float


def window_params(student_id) -> tuple[int, int]:
    sid = str(student_id or "")
    if not sid.isdigit():
        raise SystemExit("STUDENT_ID must be set (digits only) in .env")
    return PARAMS[int(sid) % 3]


def window_start(ts: float, size: int) -> int:
    return int(ts // size * size)


def is_closed(wstart: int, size: int, max_ts: float, lateness: int) -> bool:
    """Watermark = max event time seen - lateness. Window closed once end <= watermark."""
    return wstart + size <= max_ts - lateness


def classify(ev: Event, max_ts: float, size: int, lateness: int):
    """Returns ('on_time'|'late', new_max_ts)."""
    new_max = max(max_ts, ev.ts)
    closed = is_closed(window_start(ev.ts, size), size, new_max, lateness)
    return ("late" if closed else "on_time"), new_max


def validate(raw) -> Event:
    try:
        obj = json.loads(raw)
    except (ValueError, TypeError) as e:
        raise ValidationError(f"invalid_json: {e}")
    if not isinstance(obj, dict):
        raise ValidationError("not_an_object")
    missing = [k for k in REQUIRED if obj.get(k) is None]
    if missing:
        raise ValidationError("missing_fields: " + ",".join(missing))
    for name in ("event_id", "entity_id"):
        v = obj[name]
        if not isinstance(v, str) or not v.strip():
            raise ValidationError(f"bad_{name}")
    for name in ("ts", "value"):
        v = obj[name]
        if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v):
            raise ValidationError(f"bad_{name}: not a finite number")
    if obj["ts"] <= 0:
        raise ValidationError("bad_ts: non-positive")
    return Event(obj["event_id"], float(obj["ts"]), obj["entity_id"], float(obj["value"]))
