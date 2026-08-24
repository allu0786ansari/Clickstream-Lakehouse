"""
tests/unit/test_event_factory.py
â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
Phase 2 test suite â€” event schema and factory behave as documented.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone

import pytest

from producer.event_factory import SessionPool, generate_event, EVENT_TYPE_WEIGHTS
from producer.schemas import ClickstreamEvent, EVENT_TYPES


def test_generate_event_has_valid_event_type():
    pool = SessionPool(size=10)
    event = generate_event(pool)
    assert event.event_type in EVENT_TYPES


def test_generate_event_json_round_trips():
    pool = SessionPool(size=10)
    event = generate_event(pool)
    payload = json.loads(event.to_json())
    assert payload["event_id"] == event.event_id
    assert payload["price"] == event.price


def test_session_pool_reuses_sessions():
    pool = SessionPool(size=5)
    picks = {pool.pick() for _ in range(200)}
    # with only 5 sessions in the pool, 200 draws must repeat
    assert len(picks) <= 5


def test_event_type_weights_sum_to_one():
    assert pytest.approx(sum(EVENT_TYPE_WEIGHTS.values()), rel=1e-6) == 1.0


def test_clickstream_event_new_rejects_unknown_type():
    with pytest.raises(ValueError):
        ClickstreamEvent.new(
            event_type="not_a_real_type",
            user_id="u1", session_id="s1", product_id="p1",
            category="toys", price=9.99,
        )


def test_late_event_flag_is_stored():
    ts = datetime.now(timezone.utc)
    event = ClickstreamEvent.new(
        event_type="view_item", user_id="u1", session_id="s1",
        product_id="p1", category="toys", price=9.99,
        event_timestamp=ts, is_late=True,
    )
    assert event.is_late is True
