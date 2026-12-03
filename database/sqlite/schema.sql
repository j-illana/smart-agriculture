-- Tabla de eventos almacenados localmente por el Gateway
CREATE TABLE IF NOT EXISTS buffered_events (
    run_id             TEXT NOT NULL,
    mode               TEXT NOT NULL,
    event_id           TEXT NOT NULL,
    sensor_id          TEXT NOT NULL,
    origin_gateway_id  TEXT NOT NULL,
    temperature        REAL NOT NULL,
    air_humidity       REAL NOT NULL,
    soil_humidity      REAL NOT NULL,
    generated_at       TEXT NOT NULL,
    queued_at          INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec') * 1000 AS INTEGER)),
    attempts           INTEGER NOT NULL DEFAULT 0,
    last_attempt_at    INTEGER,
    delivered_at       TEXT,

    PRIMARY KEY (run_id, mode, event_id)
);

-- Registro de eventos cuya entrega ha sido confirmada
CREATE TABLE IF NOT EXISTS delivery_marks (
    run_id        TEXT NOT NULL,
    mode          TEXT NOT NULL,
    event_id      TEXT NOT NULL,
    delivered_at  TEXT NOT NULL,

    PRIMARY KEY (run_id, mode, event_id)
);

-- Registro de confirmaciones de replicación entre Gateways
CREATE TABLE IF NOT EXISTS replica_receipts (
    run_id    TEXT NOT NULL,
    mode      TEXT NOT NULL,
    event_id  TEXT NOT NULL,
    peer_id   TEXT NOT NULL,

    PRIMARY KEY (run_id, mode, event_id, peer_id)
);

-- Registro de avisos de entrega destinados a otros Gateways
CREATE TABLE IF NOT EXISTS delivery_notices (
    run_id    TEXT NOT NULL,
    mode      TEXT NOT NULL,
    event_id  TEXT NOT NULL,
    peer_id   TEXT NOT NULL,

    PRIMARY KEY (run_id, mode, peer_id, event_id)
);

-- Facilitar la búsqueda de eventos pendientes según su último intento de entrega
CREATE INDEX IF NOT EXISTS buffered_pending
    ON buffered_events (run_id, mode, COALESCE(last_attempt_at, queued_at))
    WHERE delivered_at IS NULL;