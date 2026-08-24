"""
spark_jobs/bronze_to_silver.py
────────────────────────────────
UPDATED (patch): two fixes against the original proposal.
1. Dedup key is now (event_id, event_timestamp), matching the proposal
   exactly — it was event_id only in every earlier phase.
2. enrich() now derives a region column from ip_address via
   spark_jobs/geo.py, closing the "no geo enrichment" gap.
trigger_mode handling (Phase 5) is unchanged.
"""
from __future__ import annotations

import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import to_date, hour, col, when, udf
from pyspark.sql.types import StringType as SparkStringType

from spark_jobs.config import CONFIG
from spark_jobs.geo import ip_to_region

_region_udf = udf(ip_to_region, SparkStringType())


def read_bronze_stream(spark: SparkSession) -> DataFrame:
    return (
        spark.readStream
        .format("delta")
        .load(CONFIG.bronze_valid_path)
        .withWatermark("event_timestamp", CONFIG.watermark_delay)
    )


def enrich(df: DataFrame) -> DataFrame:
    return (
        df
        .withColumn("event_date", to_date(col("event_timestamp")))
        .withColumn("event_hour", hour(col("event_timestamp")))
        .withColumn("revenue", when(col("event_type") == "purchase", col("price")).otherwise(0.0))
        .withColumn("region", _region_udf(col("ip_address")))  # NEW
    )


def cleanse_and_enrich(bronze: DataFrame) -> DataFrame:
    # CHANGED: dedup key now matches the original proposal — event_id +
    # event_timestamp, not event_id alone.
    deduped = bronze.dropDuplicatesWithinWatermark(["event_id", "event_timestamp"])
    return enrich(deduped)


def run(trigger_mode: str = "available_now") -> None:
    spark = (
        SparkSession.builder
        .appName("clickstream-bronze-to-silver")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    bronze = read_bronze_stream(spark)
    silver = cleanse_and_enrich(bronze)

    writer = (
        silver.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{CONFIG.checkpoint_dir}/silver")
        .partitionBy("event_date")
    )

    if trigger_mode == "continuous":
        query = writer.trigger(processingTime="15 seconds").start(CONFIG.silver_path)
    else:
        query = writer.trigger(availableNow=True).start(CONFIG.silver_path)

    query.awaitTermination()


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "available_now"
    run(trigger_mode=mode)