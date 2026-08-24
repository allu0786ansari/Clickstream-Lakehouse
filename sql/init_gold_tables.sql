-- NEW — Postgres targets for spark_jobs/sync_gold_to_postgres.py.
-- Runs alongside init_raw_events.sql on first Postgres init (Postgres
-- runs every file in docker-entrypoint-initdb.d, alphabetically).

CREATE TABLE IF NOT EXISTS gold_conversion_rate_hourly (
    window_start TIMESTAMP NOT NULL,
    window_end   TIMESTAMP NOT NULL,
    view_count INTEGER NOT NULL,
    purchase_count INTEGER NOT NULL,
    conversion_rate_pct NUMERIC(5,2) NOT NULL,
    PRIMARY KEY (window_start, window_end)
);

CREATE TABLE IF NOT EXISTS gold_active_shoppers_5min (
    window_start TIMESTAMP NOT NULL,
    window_end   TIMESTAMP NOT NULL,
    active_shoppers INTEGER NOT NULL,
    PRIMARY KEY (window_start, window_end)
);

CREATE TABLE IF NOT EXISTS gold_cart_abandonment_hourly (
    window_start TIMESTAMP NOT NULL,
    window_end   TIMESTAMP NOT NULL,
    add_to_cart_count INTEGER NOT NULL,
    purchase_count INTEGER NOT NULL,
    abandonment_rate_pct NUMERIC(5,2) NOT NULL,
    PRIMARY KEY (window_start, window_end)
);