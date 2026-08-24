"""
tests/unit/test_sync_silver_to_postgres.py
â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
Phase 6 test suite for the Postgres sync job. No live Postgres needed â€”
psycopg2.connect is mocked, so these assert on what SQL/values would
have been sent, not on a real database round-trip.
"""
from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from spark_jobs.sync_silver_to_postgres import COLUMNS, INSERT_SQL, _write_partition


def test_insert_sql_references_every_column():
    for column in COLUMNS:
        assert column in INSERT_SQL


def test_insert_sql_has_conflict_handling():
    assert "ON CONFLICT (event_id) DO NOTHING" in INSERT_SQL


def _fake_row(**overrides):
    base = {c: f"val_{c}" for c in COLUMNS}
    base.update(overrides)
    return SimpleNamespace(**base)


@patch("spark_jobs.sync_silver_to_postgres.execute_values")
@patch("spark_jobs.sync_silver_to_postgres.psycopg2.connect")
def test_write_partition_upserts_rows_in_column_order(mock_connect, mock_execute_values):
    mock_connect.return_value = MagicMock()
    rows = [_fake_row(event_id="e1"), _fake_row(event_id="e2")]

    _write_partition(rows)

    assert mock_execute_values.called
    sent_values = mock_execute_values.call_args.args[2]
    assert len(sent_values) == 2
    event_id_index = COLUMNS.index("event_id")
    assert sent_values[0][event_id_index] == "e1"
    assert sent_values[1][event_id_index] == "e2"


@patch("spark_jobs.sync_silver_to_postgres.psycopg2.connect")
def test_write_partition_skips_connection_for_empty_batch(mock_connect):
    _write_partition([])
    mock_connect.assert_not_called()
