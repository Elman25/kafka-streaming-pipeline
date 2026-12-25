"""Transactional PostgreSQL sink. One DB transaction per Kafka batch."""
from psycopg2.extras import execute_values

from .core import ValidationError, classify_partitioned, validate, watermark_ts, window_start

RECOMPUTE = """
INSERT INTO window_results (window_start, window_end, entity_id, event_count, avg_value, sum_value)
SELECT window_start, window_start + %s, entity_id, count(*), avg(value), sum(value)
FROM accepted_events
WHERE (window_start, entity_id) IN (SELECT * FROM unnest(%s::bigint[], %s::text[]))
GROUP BY window_start, entity_id
ON CONFLICT (window_start, entity_id) DO UPDATE SET
  event_count = EXCLUDED.event_count, avg_value = EXCLUDED.avg_value,
  sum_value = EXCLUDED.sum_value, updated_at = now()
"""


def _text(raw):
    if raw is None:
        return ""
    return raw.decode("utf-8", "replace").replace("\x00", "\ufffd")


def process_batch(conn, records, size, lateness, n_partitions):
    """records: [(partition, offset, raw_bytes)]. Returns (n_ok, n_late, n_dead)."""
    dead, valid = [], []
    for part, off, raw in records:
        try:
            valid.append((part, validate(raw)))
        except ValidationError as e:
            dead.append((part, off, _text(raw), str(e)))

    with conn:  # COMMIT on exit, ROLLBACK on exception
        with conn.cursor() as cur:
            if dead:
                execute_values(cur, "INSERT INTO dead_letters (kafka_partition, kafka_offset, raw_payload, reason) "
                                    "VALUES %s ON CONFLICT DO NOTHING", dead)
            acc, late, touched = [], [], set()
            if valid:
                cur.execute("SELECT kafka_partition, max_event_ts FROM watermark FOR UPDATE")
                maxes = dict(cur.fetchall())
                ids = list({e.event_id for _, e in valid})
                cur.execute("SELECT event_id FROM accepted_events WHERE event_id = ANY(%s) "
                            "UNION ALL SELECT event_id FROM late_events WHERE event_id = ANY(%s)", (ids, ids))
                seen = {r[0] for r in cur.fetchall()}  # already processed (redelivery) -> skip
                for part, ev in valid:
                    if ev.event_id in seen:
                        continue
                    seen.add(ev.event_id)
                    kind = classify_partitioned(ev, part, maxes, n_partitions, size, lateness)
                    ws = window_start(ev.ts, size)
                    if kind == "on_time":
                        acc.append((ev.event_id, ev.entity_id, ev.ts, ws, ev.value))
                        touched.add((ws, ev.entity_id))
                    else:
                        late.append((ev.event_id, ev.entity_id, ev.ts, ws, ev.value,
                                     watermark_ts(maxes, n_partitions) - lateness))
                if acc:
                    execute_values(cur, "INSERT INTO accepted_events (event_id, entity_id, ts, window_start, value) "
                                        "VALUES %s ON CONFLICT DO NOTHING", acc)
                if late:
                    execute_values(cur, "INSERT INTO late_events (event_id, entity_id, ts, window_start, value, watermark) "
                                        "VALUES %s ON CONFLICT DO NOTHING", late)
                if maxes:
                    execute_values(cur, "INSERT INTO watermark (kafka_partition, max_event_ts) VALUES %s "
                                        "ON CONFLICT (kafka_partition) DO UPDATE SET "
                                        "max_event_ts = GREATEST(watermark.max_event_ts, EXCLUDED.max_event_ts)",
                                   list(maxes.items()))
                if touched:
                    ws_list, ent_list = zip(*touched)
                    cur.execute(RECOMPUTE, (size, list(ws_list), list(ent_list)))
    return len(acc), len(late), len(dead)
