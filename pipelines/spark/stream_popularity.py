"""Trending articles: clicks per article over a sliding window (default 1 hour), written to Redis.

Reads "user-events" with Structured Streaming and windows on each event's
``event_time``. Run it with ``make stream-popularity`` (Java 17 and spark-submit).

Redis keys, both expiring after TTL_SECONDS:
  trending:1h             hash of article_id -> clicks in the newest complete window
  trending:1h:window_end  that window's end (ISO 8601, UTC)
"""

import argparse
import logging
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import redis
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.listener import StreamingQueryListener
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

logger = logging.getLogger("stream_popularity")

TOPIC = "user-events"
DEFAULT_BOOTSTRAP_SERVERS = "localhost:29092,localhost:39092,localhost:49092"
WINDOW = "1 hour"
SLIDE = "5 minutes"
WATERMARK = "10 minutes"
TRIGGER = "30 seconds"
COUNTS_KEY = "trending:1h"
WINDOW_END_KEY = "trending:1h:window_end"
TTL_SECONDS = 2 * 60 * 60

# The message written by app/api/events.py. event_time is read as a string and
# converted below; metadata is kept as raw JSON.
EVENT_SCHEMA = StructType(
    [
        StructField("schema_version", IntegerType()),
        StructField("event_id", StringType()),
        StructField("event_type", StringType()),
        StructField("user_id", StringType()),
        StructField("article_id", StringType()),
        StructField("position", IntegerType()),
        StructField("model_version", StringType()),
        StructField("metadata", StringType()),
        StructField("event_time", StringType()),
    ]
)


def parse_clicks(messages: DataFrame) -> DataFrame:
    """(article_id, event_time) for each valid click. Anything else is ignored."""
    event = F.from_json(F.col("value").cast("string"), EVENT_SCHEMA)
    return (
        messages.select(event.alias("e"))
        .where((F.col("e.schema_version") == 1) & (F.col("e.event_type") == "click"))
        .select(
            F.col("e.article_id").alias("article_id"),
            F.to_timestamp("e.event_time").alias("event_time"),
        )
        .where(F.col("article_id").isNotNull() & F.col("event_time").isNotNull())
    )


def count_clicks(
    clicks: DataFrame, window: str = WINDOW, slide: str = SLIDE, watermark: str = WATERMARK
) -> DataFrame:
    return (
        clicks.withWatermark("event_time", watermark)
        .groupBy(F.window("event_time", window, slide), "article_id")
        .count()
    )


def write_window(client: Any, window_end: int, counts: dict[str, int]) -> bool:
    """Replace the trending hash with one window. Returns False if Redis is newer."""
    stored = client.get(WINDOW_END_KEY)
    if stored is not None and datetime.fromisoformat(stored).timestamp() > window_end:
        return False

    # foreachBatch is at-least-once: after a crash Spark can run a micro-batch
    # again. We therefore store the window's absolute counts (HSET), never
    # increments (HINCRBY), so writing the same batch twice leaves Redis exactly
    # as writing it once. DEL first drops articles from the previous window, and
    # MULTI/EXEC means readers never see a half-written hash.
    pipe = client.pipeline(transaction=True)
    pipe.delete(COUNTS_KEY)
    pipe.hset(COUNTS_KEY, mapping=counts)
    pipe.expire(COUNTS_KEY, TTL_SECONDS)
    pipe.set(
        WINDOW_END_KEY, datetime.fromtimestamp(window_end, UTC).isoformat(), ex=TTL_SECONDS
    )
    pipe.execute()
    return True


def publish_newest_window(batch: DataFrame, batch_id: int, client: Any) -> None:
    """foreachBatch sink. In append mode a batch holds only windows that just closed."""
    rows = batch.select(
        F.col("window.end").cast("long").alias("window_end"), "article_id", "count"
    ).persist()
    try:
        newest = rows.agg(F.max("window_end")).first()
        if newest is None or newest[0] is None:
            return
        window_end = int(newest[0])
        counts = {
            row["article_id"]: int(row["count"])
            for row in rows.where(F.col("window_end") == window_end).collect()
        }
        written = write_window(client, window_end, counts)
        logger.info(
            "batch=%d window_end=%s articles=%d clicks=%d %s",
            batch_id,
            datetime.fromtimestamp(window_end, UTC).isoformat(),
            len(counts),
            sum(counts.values()),
            "written" if written else "skipped (Redis has a newer window)",
        )
    finally:
        rows.unpersist()


class ProgressLogger(StreamingQueryListener):
    def onQueryStarted(self, event: Any) -> None:
        logger.info("query started: %s", event.id)

    def onQueryProgress(self, event: Any) -> None:
        progress = event.progress
        states = progress.stateOperators
        logger.info(
            "progress batch=%d input_rows=%d input_rows_per_s=%.0f "
            "processed_rows_per_s=%.0f batch_ms=%d "
            "state_rows=%d dropped_by_watermark=%d watermark=%s",
            progress.batchId,
            progress.numInputRows,
            progress.inputRowsPerSecond or 0.0,
            progress.processedRowsPerSecond or 0.0,
            progress.batchDuration,
            sum(s.numRowsTotal for s in states),
            sum(s.numRowsDroppedByWatermark for s in states),
            progress.eventTime.get("watermark", "-"),
        )

    def onQueryIdle(self, event: Any) -> None:
        pass

    def onQueryTerminated(self, event: Any) -> None:
        logger.info("query terminated: %s", event.exception or "no error")


def main() -> None:
    parser = argparse.ArgumentParser(description="Stream trending article counts to Redis.")
    parser.add_argument("--checkpoint", type=Path, default=Path("data/checkpoints/trending_1h"))
    parser.add_argument("--window", default=WINDOW, help="window length (default: %(default)s)")
    parser.add_argument("--slide", default=SLIDE, help="slide interval (default: %(default)s)")
    parser.add_argument("--watermark", default=WATERMARK, help="lateness (default: %(default)s)")
    parser.add_argument(
        "--starting-offsets",
        choices=["earliest", "latest"],
        default="earliest",
        help="used only when the checkpoint is empty",
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    client = redis.Redis.from_url(
        os.getenv("REDIS_URL", "redis://localhost:6379/0"), decode_responses=True
    )
    client.ping()

    spark = (
        SparkSession.builder.appName("stream_popularity")
        .config("spark.sql.session.timeZone", "UTC")
        # Fixed for the life of a checkpoint.
        .config("spark.sql.shuffle.partitions", "6")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressLogger())
    logger.info(
        "window=%s slide=%s watermark=%s checkpoint=%s",
        args.window,
        args.slide,
        args.watermark,
        args.checkpoint,
    )

    messages = (
        spark.readStream.format("kafka")
        .option(
            "kafka.bootstrap.servers",
            os.getenv("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS),
        )
        .option("subscribe", TOPIC)
        # Used only when the checkpoint is empty; afterwards its offsets win.
        .option("startingOffsets", args.starting_offsets)
        .load()
    )
    query = (
        count_clicks(parse_clicks(messages), args.window, args.slide, args.watermark)
        .writeStream.outputMode("append")
        .foreachBatch(lambda batch, batch_id: publish_newest_window(batch, batch_id, client))
        .option("checkpointLocation", str(args.checkpoint))
        .trigger(processingTime=TRIGGER)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
