"""
tests/unit/test_medallion_transforms.py
â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
Phase 4 test suite. dropDuplicatesWithinWatermark is a streaming-only
API (it errors on a static DataFrame), so dedup itself is verified via
the end-to-end run in Day 4, not here. These tests cover the batch-safe
parts: enrichment and the three Gold aggregation functions.
"""
from __future__ import annotations

from datetime import datetime

import pytest
from pyspark.sql import SparkSession

from spark_jobs.bronze_to_silver import enrich
from spark_jobs.silver_to_gold import build_conversion_rate, build_active_shoppers, build_cart_abandonment


@pytest.fixture(scope="module")
def spark():
    session = SparkSession.builder.master("local[1]").appName("test-medallion").getOrCreate()
    yield session
    session.stop()


def _row(event_type, user_id="u1", price=10.0, ts="2026-01-01T10:15:00"):
    return {
        "event_id": "e1", "event_type": event_type, "user_id": user_id,
        "session_id": "s1", "product_id": "p1", "category": "toys",
        "price": price, "event_timestamp": datetime.fromisoformat(ts),
        "ip_address": "8.8.8.8", "is_late": False,
    }


def test_enrich_adds_expected_columns(spark):
    df = spark.createDataFrame([_row("purchase")])
    row = enrich(df).collect()[0]
    assert row["event_date"] is not None
    assert row["event_hour"] == 10
    assert row["revenue"] == 10.0
    assert row["region"] in {"US-West", "US-East", "EU-West", "EU-East", "APAC", "SA", "unknown"}


def test_enrich_revenue_zero_for_non_purchase(spark):
    df = spark.createDataFrame([_row("view_item")])
    assert enrich(df).collect()[0]["revenue"] == 0.0


def test_conversion_rate_calculation(spark):
    rows = [_row("view_item") for _ in range(8)] + [_row("purchase") for _ in range(2)]
    df = spark.createDataFrame(rows)
    result = build_conversion_rate(df).collect()[0]
    assert result["view_count"] == 8
    assert result["purchase_count"] == 2
    assert result["conversion_rate_pct"] == 25.0


def test_active_shoppers_counts_distinct_users(spark):
    rows = [_row("view_item", user_id=f"u{i}") for i in range(5)] + [_row("view_item", user_id="u0")]
    df = spark.createDataFrame(rows)
    result = build_active_shoppers(df).collect()[0]
    assert result["active_shoppers"] == 5


def test_cart_abandonment_rate_calculation(spark):
    rows = [_row("add_to_cart") for _ in range(10)] + [_row("purchase") for _ in range(4)]
    df = spark.createDataFrame(rows)
    result = build_cart_abandonment(df).collect()[0]
    assert result["add_to_cart_count"] == 10
    assert result["purchase_count"] == 4
    assert result["abandonment_rate_pct"] == 60.0
