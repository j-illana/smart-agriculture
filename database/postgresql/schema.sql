BEGIN;

-- Tabla de eventos procesados por el servidor
CREATE TABLE IF NOT EXISTS processed_events (
    processing_id      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id             TEXT NOT NULL,
    mode               TEXT NOT NULL CHECK (mode IN ('DIRECT', 'BUFFERED', 'RESILIENT')),
    event_id           UUID NOT NULL,
    sensor_id          TEXT NOT NULL,
    origin_gateway_id  TEXT NOT NULL,
    sender_gateway_id  TEXT NOT NULL,
    temperature        DOUBLE PRECISION NOT NULL,
    air_humidity       DOUBLE PRECISION NOT NULL CHECK (air_humidity BETWEEN 0 AND 100),
    soil_humidity      DOUBLE PRECISION NOT NULL CHECK (soil_humidity BETWEEN 0 AND 100),
    generated_at       TIMESTAMPTZ NOT NULL,
    received_at        TIMESTAMPTZ NOT NULL,
    processed_at       TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- Evitar el procesamiento duplicado de eventos en el modo RESILIENT
CREATE UNIQUE INDEX IF NOT EXISTS resilient_event_identity
    ON processed_events (run_id, event_id)
    WHERE mode = 'RESILIENT';

-- Facilitar las consultas de eventos por experimento y fecha
CREATE INDEX IF NOT EXISTS events_by_run_and_time
    ON processed_events (run_id, mode, generated_at);

-- Facilitar las consultas de eventos por sensor
CREATE INDEX IF NOT EXISTS events_by_sensor
    ON processed_events (sensor_id, generated_at);

-- Facilitar las consultas de eventos por Gateway de origen
CREATE INDEX IF NOT EXISTS events_by_origin
    ON processed_events (origin_gateway_id, generated_at);

-- Tabla de alertas generadas a partir de los eventos procesados
CREATE TABLE IF NOT EXISTS event_alerts (
    processing_id  BIGINT NOT NULL REFERENCES processed_events (processing_id),
    alert_type     TEXT NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),

    PRIMARY KEY (processing_id, alert_type)
);

-- Facilitar las consultas de alertas por tipo y fecha
CREATE INDEX IF NOT EXISTS alerts_by_type
    ON event_alerts (alert_type, created_at);

COMMIT;