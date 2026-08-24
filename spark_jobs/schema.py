"""
spark_jobs/schema.py
─────────────────────
UPDATED — added ip_address, mirroring producer/schemas.py. Still the
same "one contract, two languages" pair flagged since Phase 3 — no
automated sync check between the two, noted in LIMITATIONS.md.
"""
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, BooleanType

CLICKSTREAM_EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), nullable=False),
    StructField("event_type", StringType(), nullable=False),
    StructField("user_id", StringType(), nullable=False),
    StructField("session_id", StringType(), nullable=False),
    StructField("product_id", StringType(), nullable=False),
    StructField("category", StringType(), nullable=False),
    StructField("price", DoubleType(), nullable=False),
    StructField("event_timestamp", StringType(), nullable=False),
    StructField("ip_address", StringType(), nullable=True),
    StructField("is_late", BooleanType(), nullable=True),
])

VALID_EVENT_TYPES = ("view_item", "add_to_cart", "purchase", "remove_from_cart")