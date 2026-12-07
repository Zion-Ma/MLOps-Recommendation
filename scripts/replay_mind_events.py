"""Replay MIND behaviors into the "user-events" topic at a fixed rate.

Each shown candidate becomes an impression event and each clicked one also a
click event, in the same message format the API produces. Every event carries
the run_id in its metadata, so its rows can be counted in Postgres:

    python -m scripts.replay_mind_events --news news.tsv --behaviors behaviors.tsv
"""

import argparse
import json
import logging
import os
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from itertools import islice
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

from confluent_kafka import KafkaError, Message, Producer
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.db.models import Article, User
from app.db.session import SessionLocal
from app.streaming.producer import DEFAULT_BOOTSTRAP_SERVERS, SCHEMA_VERSION, TOPIC
from pipelines.ingest_mind import (
    BEHAVIOR_COLUMNS,
    NEWS_COLUMNS,
    article_from_news_row,
    iter_tsv_rows,
    parse_impressions,
)

logger = logging.getLogger("replay_mind_events")

DEFAULT_RATE = 2000.0
LOG_INTERVAL_SECONDS = 5.0
# Longer than librdkafka's default delivery timeout (300 s).
FLUSH_TIMEOUT_SECONDS = 330.0


def map_articles(db: Session, news_path: Path) -> tuple[dict[str, UUID], int]:
    """MIND news id -> article UUID already in Postgres, plus the number unmapped."""
    by_external_id: dict[str, UUID] = {}
    by_url: dict[str, UUID] = {}
    for article_id, source, external_id, url in db.execute(
        select(Article.id, Article.source, Article.external_id, Article.url)
    ):
        if source == "mind" and external_id is not None:
            by_external_id[external_id] = article_id
        by_url[url] = article_id

    mapping: dict[str, UUID] = {}
    missing = 0
    for row in iter_tsv_rows(news_path, NEWS_COLUMNS):
        article = article_from_news_row(row)
        if article is None or article.external_id is None:
            continue
        # Same lookup order as ingestion, which dedupes on URL too.
        found = by_external_id.get(article.external_id) or by_url.get(article.url)
        if found is None:
            missing += 1
        else:
            mapping[article.external_id] = found
    return mapping, missing


def map_users(db: Session, behaviors_path: Path, create_missing: bool) -> dict[str, UUID]:
    """MIND user id -> user UUID, creating unknown users as the API does."""
    wanted = {row["user_id"] for row in iter_tsv_rows(behaviors_path, BEHAVIOR_COLUMNS)}
    mapping = {
        external_id: user_id
        for user_id, external_id in db.execute(select(User.id, User.external_id))
        if external_id in wanted
    }
    missing = sorted(wanted - mapping.keys())
    logger.info("Users: %d found, %d missing", len(mapping), len(missing))
    if missing and create_missing:
        users = [User(id=uuid4(), external_id=external_id) for external_id in missing]
        new_ids = {str(user.external_id): user.id for user in users}
        db.add_all(users)
        db.commit()
        mapping.update(new_ids)
        logger.info("Users: created %d", len(users))
    return mapping


def iter_events(
    behaviors_path: Path,
    articles: dict[str, UUID],
    users: dict[str, UUID],
    run_id: str,
) -> Iterator[tuple[str, dict[str, Any]]]:
    """Yield (message key, event) pairs. Unmapped users and articles are skipped."""
    for row in iter_tsv_rows(behaviors_path, BEHAVIOR_COLUMNS):
        user_id = users.get(row["user_id"])
        if user_id is None:
            continue
        for position, (news_id, clicked) in enumerate(
            parse_impressions(row["impressions"]), start=1
        ):
            article_id = articles.get(news_id)
            if article_id is None:
                continue
            for event_type in ("impression", "click") if clicked else ("impression",):
                yield (
                    str(user_id),
                    {
                        "schema_version": SCHEMA_VERSION,
                        "event_id": str(uuid4()),
                        "event_type": event_type,
                        "user_id": str(user_id),
                        "article_id": str(article_id),
                        "position": position,
                        "model_version": "mind-replay",
                        "metadata": {
                            "run_id": run_id,
                            "mind_impression_id": row["impression_id"],
                        },
                        "event_time": datetime.now(UTC).isoformat(),
                    },
                )


def replay(
    producer: Producer, events: Iterator[tuple[str, dict[str, Any]]], rate: float
) -> tuple[int, int, int]:
    """Produce the events at `rate` per second. Returns (sent, acked, failed)."""
    sent = acked = failed = 0

    def on_delivery(err: KafkaError | None, _: Message) -> None:
        nonlocal acked, failed
        if err is None:
            acked += 1
        else:
            failed += 1
            if failed <= 10:
                logger.error("Delivery failed: %s", err)

    start = time.monotonic()
    next_log = start + LOG_INTERVAL_SECONDS
    for key, event in events:
        delay = start + sent / rate - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        value = json.dumps(event).encode()
        while True:
            try:
                producer.produce(TOPIC, key=key.encode(), value=value, on_delivery=on_delivery)
                break
            except BufferError:  # local queue full: wait for room
                producer.poll(0.1)
        sent += 1
        producer.poll(0)
        if time.monotonic() >= next_log:
            logger.info("sent=%d acked=%d failed=%d", sent, acked, failed)
            next_log += LOG_INTERVAL_SECONDS

    producer.flush(FLUSH_TIMEOUT_SECONDS)
    elapsed = time.monotonic() - start
    logger.info(
        "Done: sent=%d acked=%d failed=%d unresolved=%d in %.1f s (%.0f acked/s)",
        sent,
        acked,
        failed,
        sent - acked - failed,
        elapsed,
        acked / elapsed if elapsed else 0.0,
    )
    return sent, acked, failed


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Replay MIND behaviors into Kafka.")
    parser.add_argument("--news", type=Path, required=True)
    parser.add_argument("--behaviors", type=Path, required=True)
    parser.add_argument("--rate", type=float, default=DEFAULT_RATE, help="events per second")
    parser.add_argument("--limit", type=int, default=None, help="stop after this many events")
    parser.add_argument("--run-id", default=None)
    parser.add_argument(
        "--skip-missing-users",
        action="store_true",
        help="skip users not in Postgres instead of creating them",
    )
    args = parser.parse_args()
    if args.rate <= 0:
        parser.error("--rate must be positive")
    return args


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args()
    run_id = args.run_id or str(uuid4())

    with SessionLocal() as db:
        articles, missing_articles = map_articles(db, args.news)
        logger.info("Articles: %d found, %d missing (skipped)", len(articles), missing_articles)
        if not articles:
            raise SystemExit("No MIND articles in Postgres; run pipelines.ingest_mind first")
        users = map_users(db, args.behaviors, create_missing=not args.skip_missing_users)

    producer = Producer(
        {
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS),
            "acks": "all",
            "enable.idempotence": True,
        }
    )
    logger.info("run_id=%s rate=%.0f/s", run_id, args.rate)
    events = islice(iter_events(args.behaviors, articles, users, run_id), args.limit)
    sent, acked, _ = replay(producer, events, args.rate)
    if acked != sent:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
