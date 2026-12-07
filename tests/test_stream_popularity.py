import json
from collections.abc import Iterator
from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest

from tests.spark_support import SPARK_MARKS

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from pipelines.spark import stream_popularity as sp  # noqa: E402

pytestmark = SPARK_MARKS


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    session = (
        SparkSession.builder.master("local[1]")
        .appName("stream-popularity-test")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()


def message(event_type="click", article="a", time="2026-12-07T12:02:00.123456+00:00", **extra):
    body = {
        "schema_version": 1,
        "event_type": event_type,
        "article_id": article,
        "metadata": {"run_id": "t", "n": 1},
        "event_time": time,
    }
    return (json.dumps(body | extra).encode(),)


def messages(spark, *rows):
    return spark.createDataFrame(list(rows), "value binary")


def test_only_valid_clicks_are_kept(spark):
    parsed = sp.parse_clicks(
        messages(
            spark,
            message(),
            message(event_type="impression"),
            message(schema_version=2),
            message(time="not a time"),
            (b"not json",),
        )
    )

    assert [row.article_id for row in parsed.collect()] == ["a"]


def test_clicks_are_counted_per_article_in_sliding_windows(spark):
    clicks = sp.parse_clicks(messages(spark, message(), message(), message(article="b")))

    rows = sp.count_clicks(clicks).collect()

    # One hour sliding by five minutes: every click falls in 12 windows.
    assert len(rows) == 24
    assert {(r.article_id, r["count"]) for r in rows} == {("a", 2), ("b", 1)}


def test_sink_publishes_only_the_newest_window(spark):
    clicks = sp.parse_clicks(
        messages(spark, message(), message(article="b", time="2026-12-07T12:07:00+00:00"))
    )
    client = MagicMock()
    client.get.return_value = None

    sp.publish_newest_window(sp.count_clicks(clicks), 0, client)

    pipe = client.pipeline.return_value
    # The newest window is 12:05-13:05, which holds only the 12:07 click.
    pipe.hset.assert_called_once_with("trending:1h", mapping={"b": 1})
    assert pipe.set.call_args.args == ("trending:1h:window_end", "2026-12-07T13:05:00+00:00")


def test_older_window_does_not_overwrite_newer():
    client = MagicMock()
    client.get.return_value = "2026-12-07T13:05:00+00:00"
    end = int(datetime(2026, 12, 7, 13, 0, tzinfo=UTC).timestamp())

    assert sp.write_window(client, end, {"a": 1}) is False
    client.pipeline.assert_not_called()
    assert sp.write_window(client, end + 300, {"a": 1}) is True  # replay of the same window


def test_window_and_slide_are_configurable(spark):
    clicks = sp.parse_clicks(messages(spark, message()))

    rows = sp.count_clicks(clicks, "5 minutes", "1 minute", "30 seconds").collect()

    assert len(rows) == 5
    assert {(r.window.end - r.window.start).total_seconds() for r in rows} == {300}
