# Design document

Author: **[FULL NAME]**, student ID **[ID]**

## 1. Partition count and message key
- 3 partitions (`app/config.py:20`), key = `entity_id` (`app/producer.py:39`).
- Kafka hashes the key, so all events of one entity go to one partition and keep their send order.
  Ordering is guaranteed **per entity only**, not globally. Windows are per entity, so that is all we need.
- 3 partitions allow up to 3 parallel consumers in the group; 20 entities spread well across 3 partitions.
- The producer is idempotent with `acks=all` (`app/producer.py:27`), so retries cannot reorder or duplicate.

## 2. Consumer killed after DB write, before offset commit
- Batch is redelivered after restart. The DB transaction commits at `app/sink.py:33` (`with conn:`),
  the offset commit is afterwards at `app/consumer.py:36`; auto-commit is off (`app/consumer.py:15`).
- Redelivery is safe because: events already stored are skipped (`app/sink.py:47`, lookup of known `event_id`s),
  inserts use `ON CONFLICT DO NOTHING` (`app/sink.py:37,59,62`), and window rows are **recomputed from
  `accepted_events`** and upserted by `(window_start, entity_id)` (`app/sink.py:12`), never incremented.
  Skipping known events also keeps their on-time/late classification stable even though the watermark has advanced.
- Protects against: lost data (offset committed before DB write) and double counting (replay after crash).

## 3. When is a window closed?
- Watermark = max event time seen − allowed lateness (`app/core.py:34`, `is_closed`). A window is closed when
  `window_end <= watermark`. The max event time is persisted in table `watermark` (updated in the same transaction).
- Event within the allowance: inserted into `accepted_events`, its w# Design document

Author: **[FULL NAME]**, student ID **[ID]**

## 1. Partition count and message key
- 3 partitions (`app/config.py:20`), key = `entity_id` (`app/producer.py:39`).
- Kafka hashes the key, so all events of one entity go to one partition and keep their send order.
  Ordering is guaranteed **per entity only**, not globally. Windows are per entity, so that is all we need.
- 3 partitions allow up to 3 parallel consumers in the group; 20 entities spread well across 3 partitions.
- The producer is idempotent with `acks=all` (`app/producer.py:27`), so retries cannot reorder or duplicate.

## 2. Consumer killed after DB write, before offset commit
- Batch is redelivered after restart. The DB transaction commits at `app/sink.py:33` (`with conn:`),
  the offset commit is afterwards at `app/consumer.py:36`; auto-commit is off (`app/consumer.py:15`).
- Redelivery is safe because: events already stored are skipped (`app/sink.py:47`, lookup of known `event_id`s),
  inserts use `ON CONFLICT DO NOTHING` (`app/sink.py:36,59,62`), and window rows are **recomputed from
  `accepted_events`** and upserted by `(window_start, entity_id)` (`app/sink.py:12`), never incremented.
  Skipping known events also keeps their on-time/late classification stable even though the watermark has advanced.
- Protects against: lost data (offset committed before DB write) and double counting (replay after crash).

## 3. When is a window closed?
- Watermark = MIN over partitions of the per-partition max event time (`app/core.py:46`), minus the allowed lateness.
  A window is closed when `window_end <= watermark` (`app/core.py:34`, `is_closed`). Per-partition maxima are persisted in table
  `watermark` in the same transaction (`app/sink.py:65`). Min-of-partitions avoids false late events when one partition is ahead (backlog after a restart).
- Event within the allowance: inserted into `accepted_events`, its window is recomputed and upserted.
- Event after closure (`app/core.py:52`, `classify_partitioned`): stored in `late_events` with the watermark at that moment
  (`app/sink.py:62`). It never touches `window_results`.

## 4. Delivery guarantee
- **At-least-once delivery + idempotent sink = effectively-once results.** Verified by killing the consumer and
  comparing the tables / running `verify`.
- Limits: dead letters are deduplicated by (partition, offset), so re-publishing the same file into the same topic
  would duplicate them (reset with `docker compose down -v`). An idle partition (no data) holds the watermark back, so windows stay open longer; a far-future timestamp from one entity can still advance its partition's watermark.
- Strengthen: Kafka transactions (consume-transform-produce) are not applicable to a DB sink; instead store offsets in
  PostgreSQL in the same transaction and `seek()` on start; use a per-partition watermark; add a dedup TTL on `event_id`.

## Measurements
Run `scripts/bench.sh` (200k events, `SPEED=0`, batches of 500). Throughput = events processed / (last batch end − first
batch start), printed by the consumer as `IDLE ... throughput=N events/s`.

- Result: **[N] events/s** on [your machine, Docker version].
- Limiting factor: one consumer process, one synchronous PostgreSQL transaction + `commit()` round trip per batch,
  plus the recompute-upsert over touched windows. Larger `BATCH_SIZE` or more consumers (up to 3 partitions) raise it.
indow is recomputed and upserted.
- Event after closure (`app/core.py:39`, `classify`): stored in `late_events` with the watermark at that moment
  (`app/sink.py:61`). It never touches `window_results`.

## 4. Delivery guarantee
- **At-least-once delivery + idempotent sink = effectively-once results.** Verified by killing the consumer and
  comparing the tables / running `verify`.
- Limits: dead letters are deduplicated by (partition, offset), so re-publishing the same file into the same topic
  would duplicate them (reset with `docker compose down -v`). The watermark is a global max, so one entity with a
  far-future timestamp would close all windows.
- Strengthen: Kafka transactions (consume-transform-produce) are not applicable to a DB sink; instead store offsets in
  PostgreSQL in the same transaction and `seek()` on start; use a per-partition watermark; add a dedup TTL on `event_id`.

## Measurements
Run `scripts/bench.sh` (200k events, `SPEED=0`, batches of 500). Throughput = events processed / (last batch end − first
batch start), printed by the consumer as `IDLE ... throughput=N events/s`.

- Result: **[N] events/s** on [your machine, Docker version].
- Limiting factor: one consumer process, one synchronous PostgreSQL transaction + `commit()` round trip per batch,
  plus the recompute-upsert over touched windows. Larger `BATCH_SIZE` or more consumers (up to 3 partitions) raise it.
