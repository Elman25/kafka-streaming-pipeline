CREATE TABLE accepted_events (
  event_id     TEXT PRIMARY KEY,
  entity_id    TEXT NOT NULL,
  ts           DOUBLE PRECISION NOT NULL,
  window_start BIGINT NOT NULL,
  value        DOUBLE PRECISION NOT NULL
);
CREATE INDEX accepted_events_window_idx ON accepted_events (window_start, entity_id);

CREATE TABLE window_results (
  window_start BIGINT NOT NULL,           -- epoch seconds
  window_end   BIGINT NOT NULL,
  entity_id    TEXT NOT NULL,
  event_count  INTEGER NOT NULL,
  avg_value    DOUBLE PRECISION NOT NULL,
  sum_value    DOUBLE PRECISION NOT NULL,
  updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (window_start, entity_id)
);
CREATE TABLE accepted_events (
  event_id     TEXT PRIMARY KEY,
  entity_id    TEXT NOT NULL,
  ts           DOUBLE PRECISION NOT NULL,
  window_start BIGINT NOT NULL,
  value        DOUBLE PRECISION NOT NULL
);
CREATE INDEX accepted_events_window_idx ON accepted_events (window_start, entity_id);

CREATE TABLE window_results (
  window_start BIGINT NOT NULL,           -- epoch seconds
  window_end   BIGINT NOT NULL,
  entity_id    TEXT NOT NULL,
  event_count  INTEGER NOT NULL,
  avg_value    DOUBLE PRECISION NOT NULL,
  sum_value    DOUBLE PRECISION NOT NULL,
  updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (window_start, entity_id)
);

CREATE TABLE late_events (
  event_id     TEXT PRIMARY KEY,
  entity_id    TEXT NOT NULL,
  ts           DOUBLE PRECISION NOT NULL,
  window_start BIGINT NOT NULL,
  value        DOUBLE PRECISION NOT NULL,
  watermark    DOUBLE PRECISION NOT NULL,
  received_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE dead_letters (
  id              BIGSERIAL PRIMARY KEY,
  kafka_partition INTEGER NOT NULL,
  kafka_offset    BIGINT NOT NULL,
  raw_payload     TEXT NOT NULL,
  reason          TEXT NOT NULL,
  received_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (kafka_partition, kafka_offset)
);

CREATE TABLE watermark (            -- max event time seen, per Kafka partition
  kafka_partition INTEGER PRIMARY KEY,
  max_event_ts    DOUBLE PRECISION NOT NULL
);

CREATE TABLE late_events (
  event_id     TEXT PRIMARY KEY,
  entity_id    TEXT NOT NULL,
  ts           DOUBLE PRECISION NOT NULL,
  window_start BIGINT NOT NULL,
  value        DOUBLE PRECISION NOT NULL,
  watermark    DOUBLE PRECISION NOT NULL,
  received_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE dead_letters (
  id              BIGSERIAL PRIMARY KEY,
  kafka_partition INTEGER NOT NULL,
  kafka_offset    BIGINT NOT NULL,
  raw_payload     TEXT NOT NULL,
  reason          TEXT NOT NULL,
  received_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (kafka_partition, kafka_offset)
);

CREATE TABLE watermark (
  id           INTEGER PRIMARY KEY CHECK (id = 1),
  max_event_ts DOUBLE PRECISION NOT NULL
);
INSERT INTO watermark VALUES (1, 0);
