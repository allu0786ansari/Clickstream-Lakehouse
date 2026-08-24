-- UPDATED — added ip_address and region columns, synced from Silver's
-- new geo enrichment. Runs once, automatically, on first Postgres init
-- (empty data volume only — "docker compose down -v" re-triggers it).

CREATE TABLE IF NOT EXISTS raw_events (
    event_id         TEXT PRIMARY KEY,
    event_type       TEXT NOT NULL,
    user_id          TEXT NOT NULL,
    session_id       TEXT NOT NULL,
    product_id       TEXT NOT NULL,
    category         TEXT NOT NULL,
    price            NUMERIC(10, 2) NOT NULL,
    event_timestamp  TIMESTAMP NOT NULL,
    ip_address       TEXT,
    region           TEXT,
    is_late          BOOLEAN,
    event_date       DATE NOT NULL,
    event_hour       INTEGER NOT NULL,
    revenue          NUMERIC(10, 2) NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_raw_events_session_id ON raw_events (session_id);
CREATE INDEX IF NOT EXISTS idx_raw_events_user_id ON raw_events (user_id);
CREATE INDEX IF NOT EXISTS idx_raw_events_event_date ON raw_events (event_date);