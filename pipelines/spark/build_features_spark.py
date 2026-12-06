"""Build point-in-time-correct ranking features from raw MIND TSVs with PySpark.

Replaces the leaky ORM-based ``pipelines.build_ranking_dataset``. For a candidate shown at
impression time ``t``:

* ``article_popularity`` = clicks on that article with time strictly < ``t`` (candidate clicks
  at their impression time) plus the article's history clicks (each user's history counted once).
* ``user_category_affinity`` = share of that user's clicks with time strictly < ``t`` that fall
  in the candidate's category.

A user's history comes from their earliest impression only: later rows' histories contain clicks
made after earlier impressions, which would leak. Later clicks enter through timestamped
candidate clicks instead. History clicks get ts=0, i.e. before every impression.

Clicks and candidates are unioned into one stream so a single range-window per partition
(unboundedPreceding .. -1 on epoch seconds) yields strictly-earlier sums. No UDFs, no collect().
"""

import argparse
import logging
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from app.ranking.lightgbm_ranker import GROUP_COLUMN, LABEL_COLUMN

logger = logging.getLogger("build_features_spark")

MIND_TIME_FORMAT = "M/d/yyyy h:mm:ss a"
HISTORY_TS = 0  # epoch second assigned to history clicks: strictly before any impression


def read_news(spark: SparkSession, path: Path) -> DataFrame:
    parts = F.split(F.col("value"), "\t")
    return (
        spark.read.text(str(path))
        .select(parts[0].alias("article_id"), parts[1].alias("category"))
        .dropDuplicates(["article_id"])
    )


def read_behaviors(spark: SparkSession, path: Path) -> DataFrame:
    parts = F.split(F.col("value"), "\t")
    return spark.read.text(str(path)).select(
        parts[0].alias("group_id"),
        parts[1].alias("user_id"),
        F.unix_timestamp(parts[2], MIND_TIME_FORMAT).alias("ts"),
        parts[3].alias("history"),
        parts[4].alias("impressions"),
    )


def build_candidates(behaviors: DataFrame, news: DataFrame) -> DataFrame:
    """One row per (impression, candidate) with its 0/1 label and category."""
    exploded = behaviors.select(
        "group_id",
        "user_id",
        "ts",
        F.explode(F.split(F.trim(F.col("impressions")), " ")).alias("candidate"),
    )
    parsed = exploded.select(
        "group_id",
        "user_id",
        "ts",
        F.regexp_extract("candidate", r"^(.*)-([01])$", 1).alias("article_id"),
        F.regexp_extract("candidate", r"^(.*)-([01])$", 2).cast("int").alias(LABEL_COLUMN),
    ).where(F.col("article_id") != "")
    # Like the old pipeline, drop candidates whose article is unknown to news.tsv.
    return parsed.join(F.broadcast(news), "article_id", "inner")


def build_history_clicks(behaviors: DataFrame, news: DataFrame) -> DataFrame:
    """Each user's history from their earliest impression, one click per (user, article)."""
    first_row = Window.partitionBy("user_id").orderBy(
        F.col("ts").asc(), F.col("group_id").cast("long").asc()
    )
    earliest = (
        behaviors.withColumn("rn", F.row_number().over(first_row))
        .where(F.col("rn") == 1)
        .select("user_id", F.explode(F.split(F.trim(F.col("history")), " ")).alias("article_id"))
        .where(F.col("article_id") != "")
        .dropDuplicates(["user_id", "article_id"])
    )
    return earliest.join(F.broadcast(news), "article_id", "left")


def build_features(behaviors: DataFrame, news: DataFrame) -> DataFrame:
    candidates = build_candidates(behaviors, news)
    history = build_history_clicks(behaviors, news)

    # Unified stream. click_w: 1 if the row is a click event. is_candidate: row to emit.
    cand_rows = candidates.select(
        "user_id",
        "article_id",
        "category",
        "ts",
        "group_id",
        LABEL_COLUMN,
        F.col(LABEL_COLUMN).alias("click_w"),
        F.lit(True).alias("is_candidate"),
    )
    hist_rows = history.select(
        "user_id",
        "article_id",
        "category",
        F.lit(HISTORY_TS).cast("long").alias("ts"),
        F.lit(None).cast("string").alias("group_id"),
        F.lit(None).cast("int").alias(LABEL_COLUMN),
        F.lit(1).alias("click_w"),
        F.lit(False).alias("is_candidate"),
    )
    stream = cand_rows.unionByName(hist_rows).withColumn(
        # Affinity only counts clicks on articles with a known category (as before).
        "cat_w",
        F.when(F.col("category").isNotNull(), F.col("click_w")).otherwise(0),
    )

    strictly_before = (Window.unboundedPreceding, -1)
    by_article = Window.partitionBy("article_id").orderBy("ts").rangeBetween(*strictly_before)
    by_user = Window.partitionBy("user_id").orderBy("ts").rangeBetween(*strictly_before)
    by_user_cat = (
        Window.partitionBy("user_id", "category").orderBy("ts").rangeBetween(*strictly_before)
    )

    scored = (
        stream.withColumn("pop", F.coalesce(F.sum("click_w").over(by_article), F.lit(0)))
        .withColumn("user_total", F.coalesce(F.sum("cat_w").over(by_user), F.lit(0)))
        .withColumn("user_cat", F.coalesce(F.sum("cat_w").over(by_user_cat), F.lit(0)))
        .where(F.col("is_candidate"))
    )
    return scored.select(
        F.col(GROUP_COLUMN),
        "user_id",
        "article_id",
        F.lit(0.0).alias("bm25_score"),
        F.lit(0.0).alias("dense_score"),
        F.lit(0.0).alias("rerank_score"),
        F.lit(None).cast("double").alias("article_age_hours"),
        F.col("pop").cast("double").alias("article_popularity"),
        F.when(
            F.col("category").isNotNull() & (F.col("user_total") > 0),
            F.col("user_cat") / F.col("user_total"),
        )
        .otherwise(0.0)
        .cast("double")
        .alias("user_category_affinity"),
        F.col(LABEL_COLUMN).cast("int"),
    )


def run(spark: SparkSession, news_path: Path, behaviors_path: Path, output_path: Path) -> int:
    start = time.perf_counter()
    news = read_news(spark, news_path)
    behaviors = read_behaviors(spark, behaviors_path).cache()
    null_times = behaviors.where(F.col("ts").isNull()).count()
    if null_times:
        raise ValueError(f"{null_times} behaviors rows have an unparseable time")
    logger.info("behaviors rows (impressions): %d", behaviors.count())

    features = build_features(behaviors, news)
    features.write.mode("overwrite").parquet(str(output_path))
    # Count from the written files so the job is not recomputed.
    rows = int(spark.read.parquet(str(output_path)).count())
    elapsed = time.perf_counter() - start
    logger.info("wrote %d rows to %s in %.1fs", rows, output_path, elapsed)
    return rows


def get_spark() -> SparkSession:
    return (
        SparkSession.builder.master("local[*]")
        .appName("build_features_spark")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "32")
        .getOrCreate()
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Point-in-time ranking features with PySpark.")
    parser.add_argument("--news-path", type=Path, required=True)
    parser.add_argument("--behaviors-path", type=Path, required=True)
    parser.add_argument("--output-path", type=Path, required=True)
    return parser.parse_args()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args = parse_args()
    spark = get_spark()
    try:
        run(spark, args.news_path, args.behaviors_path, args.output_path)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
