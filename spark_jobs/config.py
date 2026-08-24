"""
spark_jobs/config.py
â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
UPDATED in Phase 6: added Postgres connection settings for
sync_silver_to_postgres.py. Everything else unchanged from Phase 4.
"""
from __future__ import annotations

import os
from dataclasses import dataclass


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


@dataclass(frozen=True)
class StreamConfig:
    kafka_bootstrap_servers: str = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    kafka_topic: str = os.environ.get("KAFKA_TOPIC", "ecommerce.clickstream")
    watermark_delay: str = os.environ.get("WATERMARK_DELAY", "10 minutes")
    shuffle_partitions: int = _int("SPARK_SHUFFLE_PARTITIONS", 4)
    checkpoint_dir: str = os.environ.get("CHECKPOINT_DIR", "/opt/lakehouse-data/_checkpoints")

    bronze_valid_path: str = os.environ.get("BRONZE_VALID_PATH", "/opt/lakehouse-data/bronze/valid")
    bronze_quarantine_path: str = os.environ.get("BRONZE_QUARANTINE_PATH", "/opt/lakehouse-data/bronze/quarantine")
    silver_path: str = os.environ.get("SILVER_PATH", "/opt/lakehouse-data/silver/events")
    gold_conversion_path: str = os.environ.get("GOLD_CONVERSION_PATH", "/opt/lakehouse-data/gold/conversion_rate_hourly")
    gold_active_shoppers_path: str = os.environ.get("GOLD_ACTIVE_SHOPPERS_PATH", "/opt/lakehouse-data/gold/active_shoppers_5min")
    gold_cart_abandonment_path: str = os.environ.get("GOLD_CART_ABANDONMENT_PATH", "/opt/lakehouse-data/gold/cart_abandonment_hourly")

    # Postgres â€” target for the Phase 6 sync job and dbt's source
    postgres_host: str = os.environ.get("POSTGRES_HOST", "postgres")
    postgres_port: int = _int("POSTGRES_PORT", 5432)
    postgres_db: str = os.environ.get("POSTGRES_DB", "warehouse")
    postgres_user: str = os.environ.get("POSTGRES_USER", "lakehouse")
    postgres_password: str = os.environ.get("POSTGRES_PASSWORD", "lakehouse")


CONFIG = StreamConfig()
