"""Write feedback events from Kafka to Postgres (consumer group "events-writer").

Delivery is at-least-once: offsets are committed only after the database
transaction commits and any dead-lettered messages are acked. The write is
idempotent (the message's event_id is the row id), so a redelivered message
never creates a second row.

    python -m pipelines.kafka.event_consumer
"""

import logging
import os
import signal
import threading
import time
from collections.abc import Callable
from typing import Any, Literal
from uuid import UUID

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, Producer, TopicPartition
from prometheus_client import Counter, Gauge, start_http_server
from pydantic import AwareDatetime, BaseModel, Field, ValidationError
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import DataError, IntegrityError
from sqlalchemy.orm import Session

from app.db.models import UserEvent
from app.db.session import SessionLocal
from app.streaming.producer import DEFAULT_BOOTSTRAP_SERVERS, TOPIC

logger = logging.getLogger(__name__)

GROUP_ID = "events-writer"
DLQ_TOPIC = "user-events.dlq"
BATCH_SIZE = 500
POLL_TIMEOUT_SECONDS = 1.0
DLQ_TIMEOUT_SECONDS = 30.0
LAG_INTERVAL_SECONDS = 5.0

CONSUMED = Counter("events_consumer_consumed_total", "Messages consumed")
INSERTED = Counter("events_consumer_inserted_total", "Rows inserted")
DUPLICATES = Counter("events_consumer_duplicates_skipped_total", "Duplicate events skipped")
DEAD_LETTERED = Counter("events_consumer_dlq_total", "Messages acked by the dead-letter topic")
LAG = Gauge("events_consumer_lag", "High watermark minus committed offset", ["partition"])


class DeadLetterError(RuntimeError):
    """A message could not be written to the dead-letter topic."""


class Event(BaseModel):
    schema_version: Literal[1]
    event_id: UUID
    event_type: Literal["impression", "click", "dwell", "skip"]
    user_id: UUID
    article_id: UUID
    position: int | None = Field(ge=0, le=2**31 - 1)
    model_version: str | None = Field(max_length=100)
    metadata: dict[str, Any] | None
    event_time: AwareDatetime


def _insert(db: Session, event: Event) -> bool:
    """Insert one event. Returns False if its event_id is already stored."""
    values: dict[str, Any] = {
        "id": event.event_id,
        "user_id": event.user_id,
        "article_id": event.article_id,
        "event_type": event.event_type,
        "position": event.position,
        "model_version": event.model_version,
        "timestamp": event.event_time,
    }
    if event.metadata is not None:
        values["event_metadata"] = event.metadata
    statement = (
        insert(UserEvent)
        .values(**values)
        .on_conflict_do_nothing(index_elements=["id"])
        .returning(UserEvent.id)
    )
    return db.execute(statement).first() is not None


def _write(db: Session, messages: list[Message]) -> list[tuple[Message, str]]:
    """Store the valid messages in one transaction; return the rejected ones."""
    rejected: list[tuple[Message, str]] = []
    inserted = duplicates = 0
    for message in messages:
        try:
            event = Event.model_validate_json(message.value() or b"")
        except ValidationError as exc:
            rejected.append((message, f"schema validation failed: {exc}"))
            continue
        try:
            # A savepoint, so one row the database refuses (e.g. an unknown
            # article) doesn't block its partition forever.
            with db.begin_nested():
                if _insert(db, event):
                    inserted += 1
                else:
                    duplicates += 1
        except (IntegrityError, DataError) as exc:
            rejected.append((message, f"rejected by database: {exc.orig}"))
    db.commit()
    INSERTED.inc(inserted)
    DUPLICATES.inc(duplicates)
    return rejected


def _dead_letter(producer: Producer, rejected: list[tuple[Message, str]]) -> None:
    """Send rejected messages to the DLQ and wait until all of them are acked."""
    acked = 0
    errors: list[KafkaError] = []

    def on_delivery(err: KafkaError | None, _: Message) -> None:
        nonlocal acked
        if err is None:
            acked += 1
        else:
            errors.append(err)

    try:
        for message, reason in rejected:
            source = f"{message.topic()}/{message.partition()}/{message.offset()}"
            producer.produce(
                DLQ_TOPIC,
                key=message.key(),
                value=message.value(),
                headers={
                    "error": reason.encode(),
                    "source": source.encode(),
                },
                on_delivery=on_delivery,
            )
        producer.flush(DLQ_TIMEOUT_SECONDS)
    except (BufferError, KafkaException) as exc:
        raise DeadLetterError(f"could not queue message for {DLQ_TOPIC}: {exc}") from exc

    DEAD_LETTERED.inc(acked)
    if acked != len(rejected):
        detail = errors[0] if errors else "timed out waiting for ack"
        raise DeadLetterError(f"{len(rejected) - acked} message(s) not acked: {detail}")


def _inject_crash_after_db_commit(batch_size: int) -> None:
    """Fault injection for drills: SIGKILL between the DB and offset commits.

    Off by default. The crash switch is read only when test mode is on. SIGKILL
    has no effect on a container's PID 1, so run the consumer under a shell.
    """
    if os.getenv("EVENTS_CONSUMER_TEST_MODE") != "1":
        return
    if os.getenv("EVENTS_CONSUMER_CRASH_AFTER_DB_COMMIT") != "1":
        return
    logger.warning(
        "FAULT INJECTION: killing after DB commit of %d messages, offsets not committed",
        batch_size,
    )
    os.kill(os.getpid(), signal.SIGKILL)


def process_batch(
    consumer: Consumer,
    producer: Producer,
    session_factory: Callable[[], Session],
    batch: list[Message],
) -> None:
    messages = []
    for message in batch:
        error = message.error()
        if error is None:
            messages.append(message)
        elif error.fatal():
            raise KafkaException(error)
        else:
            logger.warning("Consumer error: %s", error)
    if not messages:
        return
    CONSUMED.inc(len(messages))

    with session_factory() as db:
        rejected = _write(db, messages)
    if rejected:
        _dead_letter(producer, rejected)
    _inject_crash_after_db_commit(len(messages))

    # Reached only if the database commit and every DLQ ack succeeded.
    next_offsets: dict[tuple[str, int], int] = {}
    for message in messages:
        topic, partition, offset = message.topic(), message.partition(), message.offset()
        assert topic is not None and partition is not None and offset is not None
        next_offsets[topic, partition] = offset + 1
    committed = consumer.commit(
        offsets=[TopicPartition(t, p, offset) for (t, p), offset in next_offsets.items()],
        asynchronous=False,
    )
    for tp in committed or []:
        if tp.error is not None:
            raise KafkaException(tp.error)


def update_lag(consumer: Consumer) -> None:
    try:
        assignment = consumer.assignment()
        committed = consumer.committed(assignment, timeout=5.0) if assignment else []
        lags = {}
        for tp in committed:
            low, high = consumer.get_watermark_offsets(tp, timeout=5.0)
            lags[tp.partition] = high - (tp.offset if tp.offset >= 0 else low)
    except KafkaException as exc:
        logger.warning("Could not read consumer lag: %s", exc)
        return
    LAG.clear()  # drop partitions that moved to another replica
    for partition, lag in lags.items():
        LAG.labels(partition=str(partition)).set(lag)


def run(
    consumer: Consumer,
    producer: Producer,
    session_factory: Callable[[], Session],
    stop: threading.Event,
) -> None:
    """Consume until `stop` is set. The batch in hand is always finished first."""
    next_lag_update = 0.0
    try:
        consumer.subscribe([TOPIC])
        while not stop.is_set():
            batch = consumer.consume(num_messages=BATCH_SIZE, timeout=POLL_TIMEOUT_SECONDS)
            process_batch(consumer, producer, session_factory, batch)
            if time.monotonic() >= next_lag_update:
                update_lag(consumer)
                next_lag_update = time.monotonic() + LAG_INTERVAL_SECONDS
    finally:
        consumer.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS)
    consumer = Consumer(
        {
            "bootstrap.servers": servers,
            "group.id": GROUP_ID,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    producer = Producer(
        {"bootstrap.servers": servers, "acks": "all", "enable.idempotence": True}
    )

    stop = threading.Event()
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda *_: stop.set())
    start_http_server(int(os.getenv("METRICS_PORT", "9100")))

    logger.info("Consuming %s as group %s", TOPIC, GROUP_ID)
    try:
        run(consumer, producer, SessionLocal, stop)
    except Exception:
        logger.exception("Consumer stopped; offsets of the failed batch were not committed")
        raise SystemExit(1) from None
    logger.info("Consumer closed")


if __name__ == "__main__":
    main()
