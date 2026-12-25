from app.core import ValidationError, classify, validate
from app.faults import generate_stream

ARGS = dict(n=20000, entities=20, seed=7, window=60, lateness=30)


def gen(**kw):
    return generate_stream(**{**ARGS, **kw})


def test_deterministic():
    assert gen() == gen()
    assert gen() != gen(seed=8)


def test_default_rates():
    rows = gen()
    bad = late = 0
    max_ts = 0
    for _, _, p in rows:
        try:
            ev = validate(p)
        except ValidationError:
            bad += 1
            continue
        if ev.ts < max_ts:
            late += 1
        max_ts = max(max_ts, ev.ts)
    assert bad / len(rows) >= 0.01
    assert late / len(rows) >= 0.05


def test_some_events_arrive_after_window_closed():
    max_ts, closed_late, in_allowance = 0.0, 0, 0
    for _, _, p in gen():
        try:
            ev = validate(p)
        except ValidationError:
            continue
        kind, max_ts = classify(ev, max_ts, 60, 30)
        closed_late += kind == "late"
        in_allowance += kind == "on_time" and ev.ts < max_ts
    assert closed_late > 0 and in_allowance > 0


def test_arrival_order_sorted():
    arr = [a for a, _, _ in gen()]
    assert arr == sorted(arr)
