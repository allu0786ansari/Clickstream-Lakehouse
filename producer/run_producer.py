"""
producer/run_producer.py
â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€
Entrypoint: spins up N threads, each generating events at a share of the
target combined rate, pushing them to Kafka until --duration seconds
elapse (or forever if not set). Logs a running count every 5 seconds.
"""
from __future__ import annotations

import argparse
import logging
import threading
import time

from producer.config import CONFIG
from producer.event_factory import SessionPool, generate_event
from producer.kafka_producer import ClickstreamProducer

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("run_producer")

_stop = threading.Event()
_sent_count = 0
_count_lock = threading.Lock()


def _worker(events_per_second: float, session_pool: SessionPool, producer: ClickstreamProducer):
    global _sent_count
    delay = 1.0 / events_per_second if events_per_second > 0 else 0
    while not _stop.is_set():
        event = generate_event(session_pool)
        producer.send(event)
        with _count_lock:
            _sent_count += 1
        if delay:
            time.sleep(delay)


def _reporter():
    last = 0
    while not _stop.is_set():
        time.sleep(5)
        with _count_lock:
            current = _sent_count
        log.info("events sent: %d (+%d in last 5s)", current, current - last)
        last = current


def main():
    parser = argparse.ArgumentParser(description="Clickstream event producer")
    parser.add_argument("--events-per-second", type=float, default=CONFIG.events_per_second)
    parser.add_argument("--duration", type=float, default=None, help="seconds to run; omit to run forever")
    parser.add_argument("--threads", type=int, default=CONFIG.num_producer_threads)
    args = parser.parse_args()

    per_thread_rate = args.events_per_second / args.threads
    session_pool = SessionPool()
    producer = ClickstreamProducer()

    threads = [
        threading.Thread(target=_worker, args=(per_thread_rate, session_pool, producer), daemon=True)
        for _ in range(args.threads)
    ]
    reporter = threading.Thread(target=_reporter, daemon=True)

    log.info(
        "starting producer: %.1f events/sec across %d threads -> topic %r",
        args.events_per_second, args.threads, CONFIG.topic,
    )
    for t in threads:
        t.start()
    reporter.start()

    try:
        if args.duration:
            time.sleep(args.duration)
        else:
            while True:
                time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        _stop.set()
        for t in threads:
            t.join(timeout=2)
        producer.close()
        log.info("stopped. total events sent: %d", _sent_count)


if __name__ == "__main__":
    main()
