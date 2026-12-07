import json
import threading
from datetime import UTC, datetime
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from sqlalchemy import func, select
from sqlalchemy.exc import OperationalError

from app.db.models import UserEvent
from pipelines.kafka import event_consumer as ec
from tests.test_events import TestingSessionLocal, make_article, make_user


@pytest.fixture
def db():
    with TestingSessionLocal() as session:
        yield session


def message(value, offset=0, partition=0):
    msg = MagicMock()
    msg.error.return_value = None
    msg.value.return_value = value
    msg.key.return_value = b"key"
    msg.topic.return_value = "user-events"
    msg.partition.return_value = partition
    msg.offset.return_value = offset
    return msg


def event(db, **overrides):
    body = {
        "schema_version": 1,
        "event_id": str(uuid4()),
        "event_type": "click",
        "user_id": str(make_user(db).id),
        "article_id": str(make_article(db).id),
        "position": 1,
        "model_version": "m",
        "metadata": None,
        "event_time": datetime.now(UTC).isoformat(),
    }
    return body | overrides


def encode(body):
    return json.dumps(body).encode()


def rows(db, event_id):
    return db.scalar(select(func.count()).select_from(UserEvent).where(UserEvent.id == event_id))


def dlq_producer(calls, error=None, ack=True):
    """A producer that reports delivery during flush(), like the real one."""
    producer = MagicMock()
    pending = []
    producer.produce.side_effect = lambda *a, **kw: pending.append(kw["on_delivery"])

    def flush(timeout):
        if ack:
            for callback in pending:
                calls.append("dlq-ack" if error is None else "dlq-error")
                callback(error, MagicMock())
            pending.clear()
        return len(pending)

    producer.flush.side_effect = flush
    return producer


def committing_consumer(calls):
    consumer = MagicMock()
    consumer.commit.side_effect = lambda **kw: calls.append("commit")
    return consumer


def test_same_message_twice_creates_one_row(db):
    body = event(db)
    consumer = MagicMock()
    before = ec.DUPLICATES._value.get()

    for _ in range(2):  # redelivery
        ec.process_batch(consumer, MagicMock(), TestingSessionLocal, [message(encode(body))])
    ec.process_batch(consumer, MagicMock(), TestingSessionLocal, [message(encode(body))] * 2)

    assert rows(db, body["event_id"]) == 1
    assert ec.DUPLICATES._value.get() == before + 3
    assert consumer.commit.call_count == 3


@pytest.mark.parametrize("bad", [b"not json", b'{"schema_version": 2}', None])
def test_bad_message_is_dead_lettered_then_committed(bad):
    calls = []
    consumer = committing_consumer(calls)
    producer = dlq_producer(calls)

    ec.process_batch(consumer, producer, TestingSessionLocal, [message(bad, offset=7)])

    assert calls == ["dlq-ack", "commit"]
    assert producer.produce.call_args.args[0] == "user-events.dlq"
    assert producer.produce.call_args.kwargs["value"] == bad
    assert b"schema validation failed" in producer.produce.call_args.kwargs["headers"]["error"]
    [offset] = consumer.commit.call_args.kwargs["offsets"]
    assert offset.offset == 8


def test_row_refused_by_database_is_dead_lettered(db):
    refused = event(db, article_id=str(uuid4()))
    good = event(db)
    calls = []

    ec.process_batch(
        committing_consumer(calls),
        dlq_producer(calls),
        TestingSessionLocal,
        [message(encode(refused), 0), message(encode(good), 1)],
    )

    assert calls == ["dlq-ack", "commit"]
    assert rows(db, good["event_id"]) == 1
    assert rows(db, refused["event_id"]) == 0


@pytest.mark.parametrize("failure", [{"error": MagicMock()}, {"ack": False}])
def test_dlq_failure_does_not_commit(failure):
    consumer = MagicMock()
    consumer.consume.return_value = [message(b"bad")]

    with pytest.raises(ec.DeadLetterError):
        ec.run(consumer, dlq_producer([], **failure), TestingSessionLocal, threading.Event())

    consumer.commit.assert_not_called()
    consumer.close.assert_called_once()


def test_db_commit_failure_does_not_commit_offset(db):
    body = event(db)
    consumer = MagicMock()

    def failing_session():
        session = TestingSessionLocal()
        session.commit = MagicMock(side_effect=OperationalError("commit", {}, Exception("down")))
        return session

    with pytest.raises(OperationalError):
        ec.process_batch(consumer, MagicMock(), failing_session, [message(encode(body))])

    consumer.commit.assert_not_called()
    assert rows(db, body["event_id"]) == 0


def test_stop_during_batch_finishes_and_commits(db):
    body = event(db)
    stop = threading.Event()
    consumer = MagicMock()
    consumer.assignment.return_value = []

    def consume(**_):
        stop.set()  # SIGTERM arrives while the batch is being fetched
        return [message(encode(body))]

    consumer.consume.side_effect = consume

    ec.run(consumer, MagicMock(), TestingSessionLocal, stop)

    assert rows(db, body["event_id"]) == 1
    consumer.commit.assert_called_once()
    consumer.close.assert_called_once()


@pytest.mark.parametrize(
    ("env", "kills"),
    [
        ({}, False),
        ({"EVENTS_CONSUMER_CRASH_AFTER_DB_COMMIT": "1"}, False),  # not in test mode
        ({"EVENTS_CONSUMER_TEST_MODE": "1"}, False),
        ({"EVENTS_CONSUMER_TEST_MODE": "1", "EVENTS_CONSUMER_CRASH_AFTER_DB_COMMIT": "1"}, True),
    ],
)
def test_crash_injection_is_off_unless_both_switches_are_set(db, monkeypatch, env, kills):
    monkeypatch.delenv("EVENTS_CONSUMER_TEST_MODE", raising=False)
    monkeypatch.delenv("EVENTS_CONSUMER_CRASH_AFTER_DB_COMMIT", raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    kill = MagicMock()
    monkeypatch.setattr(ec.os, "kill", kill)

    ec.process_batch(MagicMock(), MagicMock(), TestingSessionLocal, [message(encode(event(db)))])

    assert kill.called is kills
