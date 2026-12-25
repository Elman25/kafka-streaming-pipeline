"""Seeded stream generator with fault injection. Pure, deterministic."""
import json
import random
import uuid


def _dump(d):
    return json.dumps(d, separators=(",", ":"))


def _corrupt(ev, rng):
    kind = rng.randrange(6)
    d = dict(ev)
    if kind == 0:
        s = _dump(ev)
        return s[: len(s) // 2]
    if kind == 1:
        del d["value"]
    elif kind == 2:
        d["value"] = "abc"
    elif kind == 3:
        d["entity_id"] = ""
    elif kind == 4:
        d["ts"] = -5
    else:
        return "###garbage###"
    return _dump(d)


def generate_stream(n, entities, seed, window, lateness, late_rate=0.06,
                    malformed_rate=0.015, beyond_share=0.4,
                    start_ts=1767225600.0, interval=0.5):
    """Returns [(arrival_ts, key, payload)] in arrival order.
    Late events are delayed; `beyond_share` of them are delayed past
    lateness + window so their window is already closed on arrival."""
    rng = random.Random(seed)
    rows = []
    for i in range(n):
        ts = round(start_ts + i * interval + rng.uniform(0, interval * 0.8), 3)
        key = f"sensor-{rng.randrange(entities):03d}"
        ev = {"event_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
              "ts": ts, "entity_id": key, "value": round(rng.gauss(50, 10), 3)}
        r = rng.random()
        arrival, payload = ts, _dump(ev)
        if r < malformed_rate:
            payload = _corrupt(ev, rng)
        elif r < malformed_rate + late_rate:
            if rng.random() < beyond_share:
                delay = rng.uniform(lateness + window + 5, lateness + window + 60)
            else:
                delay = rng.uniform(1, lateness * 0.9)
            arrival = ts + delay
        rows.append((arrival, i, key, payload))
    rows.sort(key=lambda r: (r[0], r[1]))
    return [(a, k, p) for a, _, k, p in rows]
