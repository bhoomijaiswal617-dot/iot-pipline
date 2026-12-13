CREATE TABLE sensor_readings (
    event_id       TEXT PRIMARY KEY,
    device_id      TEXT NOT NULL,
    event_time     TIMESTAMPTZ NOT NULL,
    temperature_c  DOUBLE PRECISION NOT NULL,
    humidity       DOUBLE PRECISION,
    battery_pct    DOUBLE PRECISION,
    location       TEXT,
    schema_version INT NOT NULL,
    extra          JSONB,
    ingested_at    TIMESTAMPTZ DEFAULT now()
);