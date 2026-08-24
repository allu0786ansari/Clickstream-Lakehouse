"""
tests/unit/test_sync_gold_to_postgres.py
───────────────────────────────────────────
Patch test suite for the Gold->Postgres sync job. No live Postgres or
Spark needed — these only test the pure SQL-string builder and the spec
list's own consistency.
"""
from __future__ import annotations

from spark_jobs.sync_gold_to_postgres import _upsert_sql, _SYNC_SPECS


def test_upsert_sql_has_conflict_update_clause():
    sql = _upsert_sql(
        "gold_conversion_rate_hourly",
        ["window_start", "window_end", "view_count", "purchase_count", "conversion_rate_pct"],
    )
    assert "ON CONFLICT (window_start, window_end) DO UPDATE SET" in sql
    assert "view_count = EXCLUDED.view_count" in sql
    assert "purchase_count = EXCLUDED.purchase_count" in sql


def test_upsert_sql_never_updates_key_columns():
    sql = _upsert_sql("gold_active_shoppers_5min", ["window_start", "window_end", "active_shoppers"])
    assert "window_start = EXCLUDED.window_start" not in sql
    assert "window_end = EXCLUDED.window_end" not in sql


def test_all_three_sync_specs_have_matching_key_columns():
    for spec in _SYNC_SPECS:
        assert "window_start" in spec["columns"]
        assert "window_end" in spec["columns"]