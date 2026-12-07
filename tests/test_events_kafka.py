import json
from datetime import datetime
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient

from app.db.models import UserEvent
from app.db.session import get_db
from app.main import app
from app.monitoring.metrics import EVENT_DELIVERY_FAILURES
from app.streaming import producer as producer_module
from tests.test_events import TestingSessionLocal, make_article, make_user


@pytest.fixture
def db():
    session = TestingSessionLocal()
    try:
        yield session
    finally:
        session.rollback()
        session.close()


@pytest.fixture
def kafka(monkeypatch):
    mock = MagicMock()
    mock.flush.return_value = 0
    factory = MagicMock(return_value=mock)
    monkeypatch.setattr(producer_module, "Producer", factory)
    monkeypatch.setenv("EVENTS_BACKEND", "kafka")
    mock.factory = factory
    return mock


@pytest.fixture
def client(db, kafka):
    app.dependency_overrides[get_db] = lambda: db
    try:
        with TestClient(app) as test_client:  # runs the lifespan
            yield test_client
    finally:
        app.dependency_overrides.clear()


@pytest.mark.parametrize("event_type", ["impression", "click", "dwell", "skip"])
def test_publishes_event_and_returns_202(client, db, kafka, event_type):
    user = make_user(db)
    article = make_article(db)

    response = client.post(
        f"/events/{event_type}",
        json={
            "user_id": user.external_id,
            "article_id": str(article.id),
            "position": 3,
            "model_version": "test-model",
            "metadata": {"slot": "homepage"},
        },
    )

    assert response.status_code == 202
    event_id = response.json()["event_id"]
    topic = kafka.produce.call_args.args[0]
    sent = kafka.produce.call_args.kwargs
    value = json.loads(sent["value"])
    assert topic == "user-events"
    assert sent["key"] == str(user.id).encode()
    assert datetime.fromisoformat(value.pop("event_time")).tzinfo is not None
    assert value == {
        "schema_version": 1,
        "event_id": event_id,
        "event_type": event_type,
        "user_id": str(user.id),
        "article_id": str(article.id),
        "position": 3,
        "model_version": "test-model",
        "metadata": {"slot": "homepage"},
    }
    assert db.get(UserEvent, UUID(event_id)) is None


def test_producer_config(client, kafka):
    config = kafka.factory.call_args.args[0]
    assert config["acks"] == "all"
    assert config["enable.idempotence"] is True


@pytest.mark.parametrize("missing", ["user", "article"])
def test_validation_still_applies(client, db, kafka, missing):
    user_id = uuid4() if missing == "user" else make_user(db).id
    article_id = uuid4() if missing == "article" else make_article(db).id

    response = client.post(
        "/events/click", json={"user_id": str(user_id), "article_id": str(article_id)}
    )

    assert response.status_code == 404
    kafka.produce.assert_not_called()


def test_full_queue_returns_503(client, db, kafka):
    kafka.produce.side_effect = BufferError("queue full")

    response = client.post(
        "/events/click",
        json={"user_id": str(make_user(db).id), "article_id": str(make_article(db).id)},
    )

    assert response.status_code == 503


def test_delivery_failure_increments_counter():
    before = EVENT_DELIVERY_FAILURES._value.get()

    producer_module._on_delivery(None, MagicMock())
    producer_module._on_delivery(MagicMock(), MagicMock())

    assert EVENT_DELIVERY_FAILURES._value.get() == before + 1


def test_producer_flushed_on_shutdown(kafka):
    with TestClient(app):
        kafka.flush.assert_not_called()

    kafka.flush.assert_called_once()


def test_invalid_backend_fails_at_startup(monkeypatch):
    monkeypatch.setenv("EVENTS_BACKEND", "kafak")

    with pytest.raises(ValueError), TestClient(app):
        pass
