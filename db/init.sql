CREATE TABLE events (
  event_id      UUID PRIMARY KEY,              -- idempotencia: evita procesar dos veces
  sensor_id     TEXT NOT NULL,
  road          TEXT NOT NULL,
  event_ts      TIMESTAMPTZ NOT NULL,          -- marca de tiempo del evento
  vehicle_count INT NOT NULL,
  avg_speed     REAL NOT NULL,
  received_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_events_sensor_ts ON events (sensor_id, event_ts);

CREATE TABLE results (
  id            BIGSERIAL PRIMARY KEY,
  event_id      UUID UNIQUE NOT NULL REFERENCES events(event_id),
  sensor_id     TEXT NOT NULL,
  road          TEXT NOT NULL,
  window_start  TIMESTAMPTZ NOT NULL,
  window_end    TIMESTAMPTZ NOT NULL,
  avg_speed_win REAL NOT NULL,
  avg_count_win REAL NOT NULL,
  level         TEXT NOT NULL,                 -- normal | moderado | alto | critico
  worker_id     TEXT NOT NULL,
  processed_at  TIMESTAMPTZ NOT NULL,
  latency_ms    DOUBLE PRECISION NOT NULL      -- processed_at - event_ts
);
CREATE INDEX idx_results_sensor ON results (sensor_id, window_end DESC);

CREATE TABLE alerts (
  id           BIGSERIAL PRIMARY KEY,
  sensor_id    TEXT NOT NULL,
  road         TEXT NOT NULL,
  type         TEXT NOT NULL,                  -- congestion | accidente
  level        TEXT NOT NULL,
  status       TEXT NOT NULL DEFAULT 'abierta',-- abierta | resuelta
  event_ts     TIMESTAMPTZ NOT NULL,
  detected_at  TIMESTAMPTZ NOT NULL,
  detection_ms DOUBLE PRECISION NOT NULL,      -- detected_at - event_ts
  closed_at    TIMESTAMPTZ,
  description  TEXT,
  entity       TEXT,                           -- entidad sugerida (simulada)
  worker_id    TEXT
);
-- una sola alerta abierta por sensor y tipo
CREATE UNIQUE INDEX uq_alert_open ON alerts (sensor_id, type) WHERE status = 'abierta';

CREATE TABLE sim_runs (
  id SERIAL PRIMARY KEY,
  generated INT, duplicates_sent INT, sensors INT,
  interval_s REAL, duration_s REAL,
  started_at TIMESTAMPTZ, finished_at TIMESTAMPTZ
);
