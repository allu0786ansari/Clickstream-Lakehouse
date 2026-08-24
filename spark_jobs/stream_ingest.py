"""
spark_jobs/stream_ingest.py
â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
Phase 3's parsing/validation/watermarking logic, UNCHANGED. The only
change in Phase 4 is the sink: Bronze Delta tables instead of the
temporary _dev_preview parquet paths.
"""
from __future__ import annotations

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import from_json, col, to_timestamp, current_timestamp
from pyspark.sql.types import StructType

from spark_jobs.config import CONFIG
from spark_jobs.schema import CLICKSTREAM_EVENT_SCHEMA, VALID_EVENT_TYPES


def build_spark_session(app_name: str = "clickstream-stream-ingest") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", CONFIG.shuffle_partitions)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def read_kafka_stream(spark: SparkSession) -> DataFrame:
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", CONFIG.kafka_bootstrap_servers)
        .option("subscribe", CONFIG.kafka_topic)
        .option("startingOffsets", "earliest")
        .load()
    )


def parse_and_validate(raw: DataFrame, schema: StructType = CLICKSTREAM_EVENT_SCHEMA) -> tuple[DataFrame, DataFrame]:
    """Unchanged from Phase 3 â€” three failure modes (unparseable JSON,
    missing required field, unknown event_type) all routed to quarantine,
    never silently dropped."""
    parsed = (
        raw.selectExpr("CAST(value AS STRING) AS json_str", "timestamp AS kafka_ingest_ts")
        .withColumn("event", from_json(col("json_str"), schema))
        .withColumn("parsed_event_timestamp", to_timestamp(col("event.event_timestamp")))
    )

    is_parseable = col("event").isNotNull()
    has_required_fields = (
        col("event.event_id").isNotNull()
        & col("event.user_id").isNotNull()
        & col("event.session_id").isNotNull()
        & col("event.product_id").isNotNull()
        & col("event.category").isNotNull()
        & col("event.price").isNotNull()
        & col("event.event_timestamp").isNotNull()
        & col("parsed_event_timestamp").isNotNull()
    )
    has_valid_type = (
        col("event.event_type").isNotNull()
        & col("event.event_type").isin(*VALID_EVENT_TYPES)
    )
    is_valid = is_parseable & has_required_fields & has_valid_type

    valid_df = (
        parsed.filter(is_valid)
        .select("event.*", "kafka_ingest_ts")
        .withColumn("event_timestamp", to_timestamp(col("event_timestamp")))
        .withWatermark("event_timestamp", CONFIG.watermark_delay)
    )

    quarantine_df = (
        parsed.filter(~is_valid)
        .select("json_str", "kafka_ingest_ts")
        .withColumn("quarantined_at", current_timestamp())
    )

    return valid_df, quarantine_df


def run() -> None:
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    raw = read_kafka_stream(spark)
    valid_df, quarantine_df = parse_and_validate(raw)

    # CHANGED (Phase 4): Delta Bronze tables instead of _dev_preview parquet.
    valid_query = (
        valid_df.writeStream
        .format("delta")
        .option("path", CONFIG.bronze_valid_path)
        .option("checkpointLocation", f"{CONFIG.checkpoint_dir}/bronze_valid")
        .outputMode("append")
        .trigger(processingTime="10 seconds")
        .start()
    )

    quarantine_query = (
        quarantine_df.writeStream
        .format("delta")
        .option("path", CONFIG.bronze_quarantine_path)
        .option("checkpointLocation", f"{CONFIG.checkpoint_dir}/bronze_quarantine")
        .outputMode("append")
        .trigger(processingTime="10 seconds")
        .start()
    )

    valid_query.awaitTermination()
    quarantine_query.awaitTermination()


if __name__ == "__main__":
    run()
