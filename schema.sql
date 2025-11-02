CREATE TABLE IF NOT EXISTS sensor_readings (
    event_id     TEXT PRIMARY KEY,
    sensor_id    TEXT NOT NULL,
    ts_utc       TIMESTAMP NOT NULL,
    value_c      NUMERIC(10,3) NOT NULL,
    source       TEXT NOT NULL DEFAULT 'stream'
);

CREATE TABLE IF NOT EXISTS sensor_bad (
    id           BIGSERIAL PRIMARY KEY,
    raw_payload  JSONB NOT NULL,
    error_msg    TEXT NOT NULL,
    received_at  TIMESTAMP NOT NULL DEFAULT now()
);
