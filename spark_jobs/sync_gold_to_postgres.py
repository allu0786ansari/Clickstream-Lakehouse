"""
spark_jobs/sync_gold_to_postgres.py
────────────────────────────────────
NEW (patch) — syncs all three Gold Delta tables into Postgres as a full-
snapshot upsert, closing the "Gold was never synced" gap against the
original proposal. A full-snapshot upsert (not a Delta streaming read)
is the right call specifically because Gold tables are small — one row
per time window. Gold is mutated in place via MERGE (Phase 4), which
isn't append-only, so a plain Delta streaming read doesn't support it
without Change Data Feed; enabling CDF and streaming the change feed
would be the natural upgrade if these tables ever grew large enough for
a full snapshot read to be expensive.
"""
from __future__ import annotations

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession

from spark_jobs.config import CONFIG

_SYNC_SPECS = [
    {
        "delta_path": CONFIG.gold_conversion_path,
        "table": "gold_conversion_rate_hourly",
        "columns": ["window_start", "window_end", "view_count", "purchase_count", "conversion_rate_pct"],
    },
    {
        "delta_path": CONFIG.gold_active_shoppers_path,
        "table": "gold_active_shoppers_5min",
        "columns": ["window_start", "window_end", "active_shoppers"],
    },
    {
        "delta_path": CONFIG.gold_cart_abandonment_path,
        "table": "gold_cart_abandonment_hourly",
        "columns": ["window_start", "window_end", "add_to_cart_count", "purchase_count", "abandonment_rate_pct"],
    },
]


def _upsert_sql(table: str, columns: list[str]) -> str:
    update_cols = [c for c in columns if c not in ("window_start", "window_end")]
    set_clause = ", ".join(f"{c} = EXCLUDED.{c}" for c in update_cols)
    return f"""
        INSERT INTO {table} ({", ".join(columns)})
        VALUES %s
        ON CONFLICT (window_start, window_end) DO UPDATE SET {set_clause}
    """


def sync_table(spark: SparkSession, delta_path: str, table: str, columns: list[str]) -> int:
    rows = spark.read.format("delta").load(delta_path).select(*columns).collect()
    if not rows:
        return 0
    values = [tuple(r[c] for c in columns) for r in rows]
    conn = psycopg2.connect(
        host=CONFIG.postgres_host, port=CONFIG.postgres_port,
        dbname=CONFIG.postgres_db, user=CONFIG.postgres_user, password=CONFIG.postgres_password,
    )
    try:
        with conn.cursor() as cur:
            execute_values(cur, _upsert_sql(table, columns), values, page_size=200)
        conn.commit()
    finally:
        conn.close()
    return len(values)


def run() -> None:
    spark = (
        SparkSession.builder
        .appName("clickstream-sync-gold-to-postgres")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    for spec in _SYNC_SPECS:
        n = sync_table(spark, spec["delta_path"], spec["table"], spec["columns"])
        print(f"synced {n} rows into {spec['table']}")


if __name__ == "__main__":
    run()