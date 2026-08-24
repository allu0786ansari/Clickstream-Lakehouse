"""
producer/event_factory.py
────────────────────────────
UPDATED — SessionPool now stores an ip_address alongside each
(user_id, session_id) pair, so a session's IP stays consistent across
its events (realistic — a user's IP doesn't change mid-session).
Event-type weighting and late-arrival simulation are unchanged.
"""
from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone

from faker import Faker

from producer.config import CONFIG
from producer.schemas import ClickstreamEvent

fake = Faker()

EVENT_TYPE_WEIGHTS = {
    "view_item": 0.65,
    "add_to_cart": 0.20,
    "remove_from_cart": 0.05,
    "purchase": 0.10,
}

PRODUCT_CATALOG_SIZE = 500
CATEGORIES = ["electronics", "apparel", "home", "beauty", "sports", "toys", "books"]


class SessionPool:
    def __init__(self, size: int = 200):
        self._sessions = [
            (str(fake.uuid4()), str(fake.uuid4()), fake.ipv4_public())
            for _ in range(size)
        ]

    def pick(self) -> tuple[str, str, str]:
        return random.choice(self._sessions)


def _pick_event_type() -> str:
    types, weights = zip(*EVENT_TYPE_WEIGHTS.items())
    return random.choices(types, weights=weights, k=1)[0]


def _maybe_late_timestamp() -> tuple[datetime, bool]:
    now = datetime.now(timezone.utc)
    if random.random() < CONFIG.late_event_probability:
        delay = random.randint(1, CONFIG.late_event_max_delay_seconds)
        return now - timedelta(seconds=delay), True
    return now, False


def generate_event(session_pool: SessionPool) -> ClickstreamEvent:
    user_id, session_id, ip_address = session_pool.pick()
    event_timestamp, is_late = _maybe_late_timestamp()
    return ClickstreamEvent.new(
        event_type=_pick_event_type(),
        user_id=user_id,
        session_id=session_id,
        product_id=f"prod-{random.randint(1, PRODUCT_CATALOG_SIZE)}",
        category=random.choice(CATEGORIES),
        price=round(random.uniform(4.99, 499.99), 2),
        ip_address=ip_address,
        event_timestamp=event_timestamp,
        is_late=is_late,
    )