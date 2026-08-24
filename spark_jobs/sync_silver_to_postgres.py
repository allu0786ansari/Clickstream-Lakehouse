"""
spark_jobs/sync_silver_to_postgres.py
────────────────────────────────────────
UPDATED — COLUMNS/INSERT_SQL now include ip_address and region, matching
Silver's new geo enrichment. Upsert logic (foreachPartition + psycopg2 +
ON CONFLICT DO NOTHING) is unchanged from Phase 6.
"""
from __future__ import annotations

import sys

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame, SparkSession

from spark_jobs.config import CONFIG

COLUMNS = [
    "event_id", "event_type", "user_id", "session_id", "product_id", "category",
    "price", "event_timestamp", "ip_address", "region", "is_late", "event_date",
    "event_hour", "revenue",
]

INSERT_SQL = """
    INSERT INTO raw_events (
        event_id, event_type, user_id, session_id, product_id, category,
        price, event_timestamp, ip_address, region, is_late, event_date,
        event_hour, revenue
    )
    VALUES %s
    ON CONFLICT (event_id) DO NOTHING
"""


def _write_partition(rows) -> None:
    rows = list(rows)
    if not rows:
        return
    conn = psycopg2.connect(
        host=CONFIG.postgres_host, port=CONFIG.postgres_port,
        dbname=CONFIG.postgres_db, user=CONFIG.postgres_user, password=CONFIG.postgres_password,
    )
    try:
        values = [tuple(getattr(r, c) for c in COLUMNS) for r in rows]
        with conn.cursor() as cur:
            execute_values(cur, INSERT_SQL, values, page_size=500)
        conn.commit()
    finally:
        conn.close()


def upsert_batch(batch_df: DataFrame, batch_id: int) -> None:
    batch_df.select(*COLUMNS).foreachPartition(_write_partition)


def read_silver_stream(spark: SparkSession) -> DataFrame:
    return spark.readStream.format("delta").load(CONFIG.silver_path)


def run(trigger_mode: str = "available_now") -> None:
    spark = (
        SparkSession.builder
        .appName("clickstream-sync-silver-to-postgres")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    silver = read_silver_stream(spark)
    writer = (
        silver.writeStream
        .foreachBatch(upsert_batch)
        .option("checkpointLocation", f"{CONFIG.checkpoint_dir}/postgres_sync")
    )
    query = (
        writer.trigger(processingTime="15 seconds").start()
        if trigger_mode == "continuous"
        else writer.trigger(availableNow=True).start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "available_now"
    run(trigger_mode=mode)