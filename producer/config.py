"""
producer/config.py
â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
All producer tuning knobs live here, sourced from environment variables
with sane local-dev defaults. Nothing in event_factory.py, kafka_producer.py,
or run_producer.py should hardcode a value that belongs here.
"""
from __future__ import annotations

import os
from dataclasses import dataclass


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


@dataclass(frozen=True)
class ProducerConfig:
    bootstrap_servers: str = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic: str = os.environ.get("KAFKA_TOPIC", "ecommerce.clickstream")
    events_per_second: float = _float("EVENTS_PER_SECOND", 5.0)
    late_event_probability: float = _float("LATE_EVENT_PROBABILITY", 0.05)
    late_event_max_delay_seconds: int = _int("LATE_EVENT_MAX_DELAY_SECONDS", 600)
    num_producer_threads: int = _int("NUM_PRODUCER_THREADS", 2)


CONFIG = ProducerConfig()
