"""
tests/unit/test_clickstream_pipeline_dag.py
â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
Phase 5 test suite. Loads the DAG file directly by path with importlib
rather than \`import airflow.dags.clickstream_pipeline\` â€” a plain package
import collides with the installed apache-airflow library itself (our
repo has a top-level airflow/ folder with the same name). This is the
standard way to unit-test logic living inside a DAG file without
triggering that collision.

Requires HOST_PROJECT_DIR to be set (the DAG module reads it at import
time) â€” any value works for these tests since they only exercise the
freshness-check functions, not the DockerOperator tasks themselves.
"""
from __future__ import annotations

import importlib.util
import os
import time

import pytest

os.environ.setdefault("HOST_PROJECT_DIR", "/tmp/not-used-by-these-tests")

DAG_PATH = os.path.join(os.path.dirname(__file__), "..", "..", "airflow", "dags", "clickstream_pipeline.py")


def _load_dag_module():
    spec = importlib.util.spec_from_file_location("clickstream_pipeline_dag", DAG_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _make_delta_log(tmp_path, mtime_offset_seconds):
    log_dir = tmp_path / "_delta_log"
    log_dir.mkdir()
    commit_file = log_dir / "00000000000000000000.json"
    commit_file.write_text("{}")
    ts = time.time() - mtime_offset_seconds
    os.utime(commit_file, (ts, ts))
    return str(tmp_path)


def test_latest_commit_age_reports_seconds_since_mtime(tmp_path):
    mod = _load_dag_module()
    table_path = _make_delta_log(tmp_path, mtime_offset_seconds=120)
    age = mod.latest_commit_age_seconds(table_path)
    assert 115 <= age <= 130


def test_missing_delta_log_raises(tmp_path):
    mod = _load_dag_module()
    with pytest.raises(FileNotFoundError):
        mod.latest_commit_age_seconds(str(tmp_path))


def test_assert_bronze_is_fresh_passes_when_recent(tmp_path):
    mod = _load_dag_module()
    table_path = _make_delta_log(tmp_path, mtime_offset_seconds=30)
    mod.assert_bronze_is_fresh(table_path, max_staleness_seconds=300)  # should not raise


def test_assert_bronze_is_fresh_fails_when_stale(tmp_path):
    mod = _load_dag_module()
    table_path = _make_delta_log(tmp_path, mtime_offset_seconds=600)
    with pytest.raises(RuntimeError):
        mod.assert_bronze_is_fresh(table_path, max_staleness_seconds=300)
