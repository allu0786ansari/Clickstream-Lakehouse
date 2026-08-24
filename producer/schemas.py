"""
producer/schemas.py
────────────────────
UPDATED — added ip_address, the field the Silver-layer geo enrichment
(spark_jobs/geo.py) reads. Everything else unchanged from Phase 2.
"""
from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from typing import Optional

EVENT_TYPES = ("view_item", "add_to_cart", "purchase", "remove_from_cart")


@dataclass
class ClickstreamEvent:
    event_id: str
    event_type: str
    user_id: str
    session_id: str
    product_id: str
    category: str
    price: float
    event_timestamp: str
    ip_address: Optional[str] = None   # NEW — one IP assigned per session, see event_factory.py
    is_late: bool = False

    @staticmethod
    def new(
        event_type: str,
        user_id: str,
        session_id: str,
        product_id: str,
        category: str,
        price: float,
        ip_address: Optional[str] = None,
        event_timestamp: Optional[datetime] = None,
        is_late: bool = False,
    ) -> "ClickstreamEvent":
        if event_type not in EVENT_TYPES:
            raise ValueError(f"Unknown event_type: {event_type!r}, must be one of {EVENT_TYPES}")
        ts = event_timestamp or datetime.now(timezone.utc)
        return ClickstreamEvent(
            event_id=str(uuid.uuid4()),
            event_type=event_type,
            user_id=user_id,
            session_id=session_id,
            product_id=product_id,
            category=category,
            price=round(price, 2),
            event_timestamp=ts.isoformat(),
            ip_address=ip_address,
            is_late=is_late,
        )

    def to_json(self) -> bytes:
        return json.dumps(asdict(self)).encode("utf-8")