"""
tests/unit/test_stream_ingest.py
â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
Phase 3 test suite. A streaming query can't be asserted on directly in a
normal test, so these tests call parse_and_validate() against a static
(batch) DataFrame built with the same columns Spark's Kafka source
produces â€” the parsing/validation logic doesn't care whether the input
DataFrame is streaming or batch, only .writeStream does.
"""
from __future__ import annotations

import json

import pytest
from pyspark.sql import SparkSession

from spark_jobs.stream_ingest import parse_and_validate

VALID_EVENT = {
    "event_id": "e1", "event_type": "view_item", "user_id": "u1",
    "session_id": "s1", "product_id": "p1", "category": "toys",
    "price": 9.99, "event_timestamp": "2026-01-01T00:00:00Z", "is_late": False,
}


@pytest.fixture(scope="module")
def spark():
    session = SparkSession.builder.master("local[1]").appName("test-stream-ingest").getOrCreate()
    yield session
    session.stop()


def _kafka_row(payload):
    value = payload if isinstance(payload, str) else json.dumps(payload)
    return (value.encode("utf-8"), "2026-01-01T00:00:00.000Z")


def test_valid_event_passes_through(spark):
    raw = spark.createDataFrame([_kafka_row(VALID_EVENT)], ["value", "timestamp"])
    valid_df, quarantine_df = parse_and_validate(raw)
    assert valid_df.count() == 1
    assert quarantine_df.count() == 0


def test_malformed_json_is_quarantined(spark):
    raw = spark.createDataFrame([_kafka_row("{not valid json")], ["value", "timestamp"])
    valid_df, quarantine_df = parse_and_validate(raw)
    assert valid_df.count() == 0
    assert quarantine_df.count() == 1


def test_missing_required_field_is_quarantined(spark):
    bad_event = dict(VALID_EVENT)
    bad_event.pop("user_id")
    raw = spark.createDataFrame([_kafka_row(bad_event)], ["value", "timestamp"])
    valid_df, quarantine_df = parse_and_validate(raw)
    assert valid_df.count() == 0
    assert quarantine_df.count() == 1


def test_unknown_event_type_is_quarantined(spark):
    bad_event = dict(VALID_EVENT)
    bad_event["event_type"] = "not_a_real_type"
    raw = spark.createDataFrame([_kafka_row(bad_event)], ["value", "timestamp"])
    valid_df, quarantine_df = parse_and_validate(raw)
    assert valid_df.count() == 0
    assert quarantine_df.count() == 1


def test_missing_event_type_is_quarantined(spark):
    bad_event = dict(VALID_EVENT)
    bad_event.pop("event_type")
    raw = spark.createDataFrame([_kafka_row(bad_event)], ["value", "timestamp"])
    valid_df, quarantine_df = parse_and_validate(raw)
    assert valid_df.count() == 0
    assert quarantine_df.count() == 1


@pytest.mark.parametrize("field", ["session_id", "product_id", "category", "price"])
def test_missing_required_business_field_is_quarantined(spark, field):
    bad_event = dict(VALID_EVENT)
    bad_event.pop(field)
    raw = spark.createDataFrame([_kafka_row(bad_event)], ["value", "timestamp"])
    valid_df, quarantine_df = parse_and_validate(raw)
    assert valid_df.count() == 0
    assert quarantine_df.count() == 1


def test_invalid_event_timestamp_is_quarantined(spark):
    bad_event = dict(VALID_EVENT)
    bad_event["event_timestamp"] = "not-a-timestamp"
    raw = spark.createDataFrame([_kafka_row(bad_event)], ["value", "timestamp"])
    valid_df, quarantine_df = parse_and_validate(raw)
    assert valid_df.count() == 0
    assert quarantine_df.count() == 1


def test_mixed_batch_splits_correctly(spark):
    bad = dict(VALID_EVENT)
    bad["event_type"] = "bogus"
    raw = spark.createDataFrame([_kafka_row(VALID_EVENT), _kafka_row(bad)], ["value", "timestamp"])
    valid_df, quarantine_df = parse_and_validate(raw)
    assert valid_df.count() == 1
    assert quarantine_df.count() == 1
