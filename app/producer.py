import os
import time

from confluent_kafka import Producer

from .config import load
from .faults import generate_stream
from .kafka_util import ensure_topic


def write_file(path, rows):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        for arrival, key, payload in rows:
            f.write(f"{arrival:.3f}\t{key}\t{payload}\n")


def read_file(path):
    with open(path) as f:
        for line in f:
            a, k, p = line.rstrip("\n").split("\t", 2)
            yield float(a), k, p


def replay(s, path):
    p = Producer({"bootstrap.servers": s.bootstrap, "acks": "all",
                  "enable.idempotence": True, "linger.ms": 5})
    t0 = time.monotonic()
    a0 = None
    n = 0
    for arrival, key, payload in read_file(path):
        a0 = arrival if a0 is None else a0
        if s.speed > 0:
            delay = (arrival - a0) / s.speed - (time.monotonic() - t0)
            if delay > 0:
                time.sleep(delay)
        while True:
            try:
                p.produce(s.topic, value=payload.encode(), key=key.encode())
                break
            except BufferError:
                p.poll(0.1)
        p.poll(0)
        n += 1
    p.flush()
    print(f"replayed {n} messages in {time.monotonic() - t0:.1f}s", flush=True)


def main():
    s = load()
    ensure_topic(s.bootstrap, s.topic, s.partitions)
    rows = generate_stream(s.n_events, s.entities, s.seed, s.window, s.lateness,
                           s.late_rate, s.malformed_rate)
    write_file(s.data_file, rows)
    print(f"wrote {len(rows)} events to {s.data_file} (window={s.window}s lateness={s.lateness}s)", flush=True)
    replay(s, s.data_file)


if __name__ == "__main__":
    main()
