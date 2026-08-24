"""
spark_jobs/silver_to_gold.py
â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
UPDATED in Phase 5: same trigger_mode treatment as bronze_to_silver.py.
build_conversion_rate / build_active_shoppers / build_cart_abandonment /
upsert_to_delta are all UNCHANGED from Phase 4.
"""
from __future__ import annotations

import sys

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import window, count, when, col, approx_count_distinct, round as spark_round

from spark_jobs.config import CONFIG


def read_silver_stream(spark: SparkSession) -> DataFrame:
    return (
        spark.readStream
        .format("delta")
        .load(CONFIG.silver_path)
        .withWatermark("event_timestamp", CONFIG.watermark_delay)
    )


def build_conversion_rate(silver: DataFrame) -> DataFrame:
    return (
        silver.groupBy(window(col("event_timestamp"), "1 hour"))
        .agg(
            count(when(col("event_type") == "view_item", True)).alias("view_count"),
            count(when(col("event_type") == "purchase", True)).alias("purchase_count"),
        )
        .withColumn(
            "conversion_rate_pct",
            spark_round(
                when(col("view_count") > 0, col("purchase_count") / col("view_count") * 100).otherwise(0.0), 2
            ),
        )
        .select(col("window.start").alias("window_start"), col("window.end").alias("window_end"),
                "view_count", "purchase_count", "conversion_rate_pct")
    )


def build_active_shoppers(silver: DataFrame) -> DataFrame:
    return (
        silver.groupBy(window(col("event_timestamp"), "5 minutes"))
        .agg(approx_count_distinct("user_id").alias("active_shoppers"))
        .select(col("window.start").alias("window_start"), col("window.end").alias("window_end"), "active_shoppers")
    )


def build_cart_abandonment(silver: DataFrame) -> DataFrame:
    return (
        silver.groupBy(window(col("event_timestamp"), "1 hour"))
        .agg(
            count(when(col("event_type") == "add_to_cart", True)).alias("add_to_cart_count"),
            count(when(col("event_type") == "purchase", True)).alias("purchase_count"),
        )
        .withColumn(
            "abandonment_rate_pct",
            spark_round(
                when(
                    col("add_to_cart_count") > 0,
                    (col("add_to_cart_count") - col("purchase_count")) / col("add_to_cart_count") * 100,
                ).otherwise(0.0), 2,
            ),
        )
        .select(col("window.start").alias("window_start"), col("window.end").alias("window_end"),
                "add_to_cart_count", "purchase_count", "abandonment_rate_pct")
    )


def upsert_to_delta(batch_df: DataFrame, batch_id: int, table_path: str, merge_keys: list[str]) -> None:
    spark = batch_df.sparkSession
    if not DeltaTable.isDeltaTable(spark, table_path):
        batch_df.write.format("delta").mode("overwrite").save(table_path)
        return
    target = DeltaTable.forPath(spark, table_path)
    condition = " AND ".join(f"target.{k} = source.{k}" for k in merge_keys)
    (
        target.alias("target")
        .merge(batch_df.alias("source"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def _start(silver, build_fn, table_path, keys, name, trigger_mode):
    writer = (
        build_fn(silver).writeStream
        .outputMode("update")
        .foreachBatch(lambda df, bid: upsert_to_delta(df, bid, table_path, keys))
        .option("checkpointLocation", f"{CONFIG.checkpoint_dir}/{name}")
    )
    if trigger_mode == "continuous":
        return writer.trigger(processingTime="30 seconds").start()
    return writer.trigger(availableNow=True).start()


def run(trigger_mode: str = "available_now") -> None:
    spark = (
        SparkSession.builder
        .appName("clickstream-silver-to-gold")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    silver = read_silver_stream(spark)

    queries = [
        _start(silver, build_conversion_rate, CONFIG.gold_conversion_path,
               ["window_start", "window_end"], "gold_conversion", trigger_mode),
        _start(silver, build_active_shoppers, CONFIG.gold_active_shoppers_path,
               ["window_start", "window_end"], "gold_active_shoppers", trigger_mode),
        _start(silver, build_cart_abandonment, CONFIG.gold_cart_abandonment_path,
               ["window_start", "window_end"], "gold_cart_abandonment", trigger_mode),
    ]
    for q in queries:
        q.awaitTermination()


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "available_now"
    run(trigger_mode=mode)
