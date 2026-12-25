import time

from confluent_kafka import Consumer, KafkaException

from .config import connect, load
from .kafka_util import ensure_topic
from .sink import process_batch


def main():
    s = load()
    ensure_topic(s.bootstrap, s.topic, s.partitions)
    conn = connect()
    c = Consumer({"bootstrap.servers": s.bootstrap, "group.id": "window-consumer",
                  "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    c.subscribe([s.topic])
    total = ok = late = dead = 0
    t_first = t_last = None
    reported = True
    print(f"consumer up: window={s.window}s lateness={s.lateness}s", flush=True)
    while True:
        msgs = c.consume(num_messages=s.batch, timeout=1.0)
        records = []
        for m in msgs:
            if m.error():
                raise KafkaException(m.error())
            records.append((m.partition(), m.offset(), m.value()))
        if not records:
            if t_last and not reported and time.monotonic() - t_last > 3:
                rate = total / max(t_last - t_first, 1e-9)
                print(f"IDLE total={total} ok={ok} late={late} dead={dead} throughput={rate:.0f} events/s", flush=True)
                reported = True
            continue
        t_first = t_first or time.monotonic()
        a, l, d = process_batch(conn, records, s.window, s.lateness, s.partitions)   # DB COMMIT happens here
        c.commit(asynchronous=False)                                   # offset commit strictly AFTER DB commit
        t_last = time.monotonic()
        total += len(records); ok += a; late += l; dead += d
        reported = False


if __name__ == "__main__":
    main()
