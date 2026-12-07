"""Kafka producer for feedback events (used when EVENTS_BACKEND=kafka)."""

import json
import logging
import os
import threading
from typing import Any

from confluent_kafka import KafkaError, Message, Producer

from app.monitoring.metrics import EVENT_DELIVERY_FAILURES

logger = logging.getLogger(__name__)

TOPIC = "user-events"
SCHEMA_VERSION = 1
DEFAULT_BOOTSTRAP_SERVERS = "localhost:29092,localhost:39092,localhost:49092"
FLUSH_TIMEOUT_SECONDS = 10.0


def events_backend() -> str:
    backend = os.getenv("EVENTS_BACKEND", "postgres")
    if backend not in ("postgres", "kafka"):
        raise ValueError(f"EVENTS_BACKEND must be 'postgres' or 'kafka', got {backend!r}")
    return backend


def _on_delivery(err: KafkaError | None, msg: Message) -> None:
    if err is not None:
        EVENT_DELIVERY_FAILURES.inc()
        logger.error("Event delivery failed for key %r: %s", msg.key(), err)


class EventPublisher:
    def __init__(self) -> None:
        self._producer = Producer(
            {
                "bootstrap.servers": os.getenv(
                    "KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS
                ),
                "acks": "all",
                "enable.idempotence": True,
            }
        )
        self._stopped = threading.Event()
        # Delivery callbacks only run inside poll()/flush(), so poll in the
        # background to report failures even when no requests are arriving.
        self._poller = threading.Thread(target=self._poll, daemon=True)
        self._poller.start()

    def _poll(self) -> None:
        while not self._stopped.is_set():
            self._producer.poll(0.1)

    def publish(self, key: str, event: dict[str, Any]) -> None:
        """Queue an event. Raises BufferError if the local queue is full."""
        self._producer.produce(
            TOPIC,
            key=key.encode(),
            value=json.dumps(event).encode(),
            on_delivery=_on_delivery,
        )

    def close(self) -> None:
        self._stopped.set()
        self._poller.join()
        remaining = self._producer.flush(FLUSH_TIMEOUT_SECONDS)
        if remaining:
            logger.error("%d events still undelivered at shutdown", remaining)
