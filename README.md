# Streaming pipeline: Kafka → windowed aggregation → PostgreSQL

**Name:** Bəşirli Elman 

**Student ID:** M2026200764

## Run
Everything runs on GitHub: set repo variable `STUDENT_ID` (Settings → Secrets and variables → Actions → Variables), then open Actions → full-pipeline → Run workflow. Output and throughput are in the run summary.

Local run (optional):
```bash
cp .env.example .env        # set STUDENT_ID and POSTGRES_PASSWORD (never commit .env)
docker compose up --build   # postgres + kafka + consumer + producer (replay)
docker compose run --rm verify   # waits until processed, recomputes with Pandas, compares
```
Reset everything (needed before a new replay): `docker compose down -v`.# Streaming pipeline: Kafka → windowed aggregation → PostgreSQL

**Name:** [FULL NAME] **Student ID:** [ID]

## Run
Everything runs on GitHub: set repo variable `STUDENT_ID` (Settings → Secrets and variables → Actions → Variables), then open Actions → full-pipeline → Run workflow. Output and throughput are in the run summary.

Local run (optional):
```bash
cp .env.example .env        # set STUDENT_ID and POSTGRES_PASSWORD (never commit .env)
docker compose up --build   # postgres + kafka + consumer + producer (replay)
docker compose run --rm verify   # waits until processed, recomputes with Pandas, compares
```
Reset everything (needed before a new replay): `docker compose down -v`.
Kill test: `docker compose kill consumer && docker compose start consumer`, then run `verify`.
Tests: `pip install -r requirements-dev.txt && pytest`.

## Event source
Seeded sensor simulator (`app/faults.py`). Fields: `event_id` (UUID), `ts` (epoch seconds, event time),
`entity_id` (`sensor-000..019`), `value` (float, ~N(50,10)). The stream is written to `/data/stream.tsv`
(`arrival<TAB>key<TAB>payload`, arrival order) and replayed at `SPEED` event-seconds per wall-second
(default 300; `SPEED=0` = max speed). Same `SEED` → identical stream.

## Fault injection (defaults)
6% late events (`LATE_RATE`), 1.5% malformed (`MALFORMED_RATE`). 40% of the late ones are delayed past
`lateness + window`, so their window is already closed on arrival. Malformed kinds: truncated JSON, garbage, missing
field, non-numeric value, empty entity, negative timestamp.

## Window settings
`STUDENT_ID % 3` → 0: 30s/10s, 1: 60s/30s, 2: 120s/60s (window/lateness). Watermark = min over partitions of the per-partition max event time − lateness.

## Validation rules
Valid JSON object; `event_id`, `entity_id` non-empty strings; `ts`, `value` finite numbers (not bool/NaN);
`ts > 0`. Failures go to `dead_letters` with the reason.

## Tables (`migrations/001_init.sql`)
`accepted_events`, `window_results` (PK window_start+entity_id; count, avg, sum), `late_events`,
`dead_letters` (UNIQUE partition+offset), `watermark`. Times are epoch seconds.

## Delivery
At-least-once from Kafka (manual offset commit after DB commit) + idempotent sink = same results after
restart. Details, file/line references and measurements: [docs/DESIGN.md](docs/DESIGN.md).

Kill test: `docker compose kill consumer && docker compose start consumer`, then run `verify`.
Tests: `pip install -r requirements-dev.txt && pytest`.

## Event source
Seeded sensor simulator (`app/faults.py`). Fields: `event_id` (UUID), `ts` (epoch seconds, event time),
`entity_id` (`sensor-000..019`), `value` (float, ~N(50,10)). The stream is written to `/data/stream.tsv`
(`arrival<TAB>key<TAB>payload`, arrival order) and replayed at `SPEED` event-seconds per wall-second
(default 300; `SPEED=0` = max speed). Same `SEED` → identical stream.

## Fault injection (defaults)
6% late events (`LATE_RATE`), 1.5% malformed (`MALFORMED_RATE`). 40% of the late ones are delayed past
`lateness + window`, so their window is already closed on arrival. Malformed kinds: truncated JSON, garbage, missing
field, non-numeric value, empty entity, negative timestamp.

## Window settings
`STUDENT_ID % 3` → 0: 30s/10s, 1: 60s/30s, 2: 120s/60s (window/lateness). Watermark = max event time − lateness.

## Validation rules
Valid JSON object; `event_id`, `entity_id` non-empty strings; `ts`, `value` finite numbers (not bool/NaN);
`ts > 0`. Failures go to `dead_letters` with the reason.

## Tables (`migrations/001_init.sql`)
`accepted_events`, `window_results` (PK window_start+entity_id; count, avg, sum), `late_events`,
`dead_letters` (UNIQUE partition+offset), `watermark`. Times are epoch seconds.

## Delivery
At-least-once from Kafka (manual offset commit after DB commit) + idempotent sink = same results after
restart. Details, file/line references and measurements: [docs/DESIGN.md](docs/DESIGN.md).
