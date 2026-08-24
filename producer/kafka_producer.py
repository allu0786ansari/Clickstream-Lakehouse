"""
producer/kafka_producer.py
â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
Thin wrapper around kafka-python's KafkaProducer. Every Kafka-specific
detail (serialization, partition key, retry/ack config) lives here so
the rest of the producer code never touches the kafka-python API directly.
"""
from __future__ import annotations

import logging

from kafka import KafkaProducer
from kafka.errors import KafkaError

from producer.config import CONFIG
from producer.schemas import ClickstreamEvent

log = logging.getLogger(__name__)


class ClickstreamProducer:
    def __init__(self):
        self._producer = KafkaProducer(
            bootstrap_servers=CONFIG.bootstrap_servers,
            value_serializer=lambda payload: payload,   # already JSON bytes, see send()
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            acks="all",
            retries=5,
            linger_ms=20,
        )

    def send(self, event: ClickstreamEvent) -> None:
        # Keying by user_id guarantees one user's events land on the same
        # partition in order â€” Phase 3's session-aware dedup depends on this.
        try:
            future = self._producer.send(
                CONFIG.topic,
                key=event.user_id,
                value=event.to_json(),
            )
            future.add_errback(self._on_error)
        except KafkaError:
            log.exception("Failed to enqueue event %s", event.event_id)

    @staticmethod
    def _on_error(exc: Exception) -> None:
        log.error("Kafka send failed: %s", exc)

    def flush(self) -> None:
        self._producer.flush()

    def close(self) -> None:
        self._producer.flush()
        self._producer.close()
