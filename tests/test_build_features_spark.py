from pathlib import Path

import pytest

pytest.importorskip("pyspark")

import pandas as pd  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

from app.ranking.lightgbm_ranker import (  # noqa: E402
    FEATURE_COLUMNS,
    GROUP_COLUMN,
    LABEL_COLUMN,
)
from pipelines.spark.build_features_spark import get_spark, run  # noqa: E402

NEWS = "N1\tA\tx\tt\ta\nN2\tB\tx\tt\ta\nN3\tA\tx\tt\ta\n"
# U1 row 2's history (N1 N2) must be ignored: only the earliest row's history counts.
# U2 row 3 shares U1 row 1's timestamp: same-instant clicks must not count.
BEHAVIORS = (
    "1\tU1\t11/11/2019 9:00:00 AM\tN1\tN2-1 N3-0\n"
    "2\tU1\t11/11/2019 10:00:00 AM\tN1 N2\tN2-0 N3-1\n"
    "3\tU2\t11/11/2019 9:00:00 AM\t\tN2-1 N3-0\n"
)


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    session = get_spark()
    yield session
    session.stop()


def test_point_in_time_features(spark: SparkSession, tmp_path: Path) -> None:
    (tmp_path / "news.tsv").write_text(NEWS)
    (tmp_path / "behaviors.tsv").write_text(BEHAVIORS)
    out = tmp_path / "out"

    assert run(spark, tmp_path / "news.tsv", tmp_path / "behaviors.tsv", out) == 6

    df = pd.read_parquet(out)
    assert {*FEATURE_COLUMNS, LABEL_COLUMN, GROUP_COLUMN} <= set(df.columns)
    assert (df[["bm25_score", "dense_score", "rerank_score"]] == 0.0).all().all()
    assert df["article_age_hours"].isna().all()

    got = {
        (r.group_id, r.article_id): (r.article_popularity, r.user_category_affinity, r.label)
        for r in df.itertuples()
    }
    assert got == {
        ("1", "N2"): (0.0, 0.0, 1),
        ("1", "N3"): (0.0, 1.0, 0),
        ("2", "N2"): (2.0, 0.5, 0),
        ("2", "N3"): (0.0, 0.5, 1),
        ("3", "N2"): (0.0, 0.0, 1),
        ("3", "N3"): (0.0, 0.0, 0),
    }
