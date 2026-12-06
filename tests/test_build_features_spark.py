import uuid
from collections import Counter
from collections.abc import Iterator
from pathlib import Path

import pytest

from tests.spark_support import SPARK_MARKS

pytest.importorskip("pyspark")

import pandas as pd  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

from app.ranking.lightgbm_ranker import (  # noqa: E402
    FEATURE_COLUMNS,
    GROUP_COLUMN,
    LABEL_COLUMN,
)
from pipelines.spark.build_features_spark import get_spark, run  # noqa: E402

pytestmark = SPARK_MARKS

# N1, N3 are category A; N2 is category B.
NEWS = "N1\tA\tx\tt\ta\nN2\tB\tx\tt\ta\nN3\tA\tx\tt\ta\n"

Features = dict[tuple[str, str], tuple[float, float, int]]


@pytest.fixture(scope="module")
def spark() -> Iterator[SparkSession]:
    session = get_spark()
    yield session
    session.stop()


def build(spark: SparkSession, tmp_path: Path, behaviors: str, news: str = NEWS) -> pd.DataFrame:
    (tmp_path / "news.tsv").write_text(news)
    (tmp_path / "behaviors.tsv").write_text(behaviors)
    out = tmp_path / "out"
    run(spark, tmp_path / "news.tsv", tmp_path / "behaviors.tsv", out)
    return pd.read_parquet(out)


def features(df: pd.DataFrame) -> Features:
    return {
        (r.group_id, r.article_id): (r.article_popularity, r.user_category_affinity, r.label)
        for r in df.itertuples()
    }


def test_output_schema_and_constants(spark: SparkSession, tmp_path: Path) -> None:
    df = build(spark, tmp_path, "1\tU1\t11/11/2019 9:00:00 AM\t\tN1-1 N2-0\n")

    assert {*FEATURE_COLUMNS, LABEL_COLUMN, GROUP_COLUMN} <= set(df.columns)
    assert (df[["bm25_score", "dense_score", "rerank_score"]] == 0.0).all().all()
    assert df["article_age_hours"].isna().all()
    assert len(df) == 2


def test_later_click_does_not_leak(spark: SparkSession, tmp_path: Path) -> None:
    """A click on N2 AFTER an impression of N2 must not change that impression's features."""
    # U1's history is N3 (category A); N2 is category B.
    first = "1\tU1\t11/11/2019 9:00:00 AM\tN3\tN1-0 N2-0\n"
    later_clicks = (
        "2\tU2\t11/11/2019 11:00:00 AM\t\tN2-1\n"  # another user clicks N2 later
        "3\tU1\t11/12/2019 12:00:00 PM\tN3\tN2-1\n"  # same user clicks N2 later
    )
    (tmp_path / "base").mkdir()
    (tmp_path / "ext").mkdir()
    base = features(build(spark, tmp_path / "base", first))
    extended = features(build(spark, tmp_path / "ext", first + later_clicks))

    for key in [("1", "N1"), ("1", "N2")]:
        assert extended[key] == base[key]
    assert base[("1", "N2")] == (0.0, 0.0, 0)  # no popularity, no B-affinity at 9:00

    # Sanity: the later clicks are counted for impressions that come after them.
    assert extended[("3", "N2")][0] == 1.0  # U2's 11:00 click, not its own click
    assert extended[("3", "N2")][1] == 0.0  # U1 has no earlier B clicks


def test_same_impression_clicks_do_not_count_each_other(
    spark: SparkSession, tmp_path: Path
) -> None:
    behaviors = (
        "1\tU1\t11/11/2019 9:00:00 AM\t\tN1-1 N2-1 N3-1\n"
        "2\tU2\t11/11/2019 9:00:00 AM\t\tN1-1 N2-0\n"  # same instant, different impression
    )
    got = features(build(spark, tmp_path, behaviors))

    assert all(pop == 0.0 and aff == 0.0 for pop, aff, _ in got.values())
    assert got[("1", "N1")][2] == got[("1", "N2")][2] == got[("1", "N3")][2] == 1


def test_history_counts_once_per_user(spark: SparkSession, tmp_path: Path) -> None:
    rows = []
    # U1: 5 impressions, same history "N1" (must count once for N1 popularity).
    for i in range(1, 6):
        rows.append(f"{i}\tU1\t11/1{i}/2019 9:00:00 AM\tN1\tN3-0\n")
    # U2: 2 impressions with history N1; U1's later rows must not add more history.
    rows.append("6\tU2\t11/11/2019 9:00:00 AM\tN1\tN3-0\n")
    rows.append("7\tU2\t11/12/2019 9:00:00 AM\tN1\tN3-0\n")
    # U3 has no history and sees N1 after everything; also U1's *later* row carries a longer
    # history (N1 N2) that must be ignored because only the earliest row's history counts.
    rows.append("8\tU1\t11/20/2019 9:00:00 AM\tN1 N2\tN3-0\n")
    rows.append("9\tU3\t11/25/2019 9:00:00 AM\t\tN1-0 N2-0\n")
    got = features(build(spark, tmp_path, "".join(rows)))

    assert got[("9", "N1")][0] == 2.0  # U1 once + U2 once, not 5 + 2 or 8
    assert got[("9", "N2")][0] == 0.0  # N2 appears only in a non-earliest history
    # U1's affinity for N3 (category A) uses history {N1 (A)} only -> 1.0
    assert got[("8", "N3")][1] == 1.0
    assert got[("1", "N3")][1] == 1.0


# --- parity with the old (Postgres-backed) pipeline -------------------------------------------


def test_labels_and_groups_match_old_pipeline(spark: SparkSession, tmp_path: Path) -> None:
    """Same fixture through ingest_mind + build_ranking_dataset must give the same rows."""
    from sqlalchemy import delete, select, text
    from sqlalchemy.exc import OperationalError

    from app.db.models import Article, User, UserEvent
    from app.db.session import SessionLocal
    from pipelines.build_ranking_dataset import build_rows
    from pipelines.ingest_mind import ingest_behaviors, ingest_news

    tag = f"P{uuid.uuid4().hex[:8]}"
    n1, n2, n3 = (f"{tag}_N{i}" for i in (1, 2, 3))
    u1, u2 = f"{tag}_U1", f"{tag}_U2"
    base_group = 9_000_000_000 + int(uuid.uuid4().int % 1_000_000) * 10
    g1, g2, g3 = (str(base_group + i) for i in (1, 2, 3))
    # Year 2099 keeps these events newest, so the old pipeline's global "latest N" includes them.
    news = "".join(
        f"{nid}\t{cat}\tsub\tTitle {nid}\tabs\thttps://example.com/{nid}\t[]\t[]\n"
        for nid, cat in ((n1, "A"), (n2, "B"), (n3, "A"))
    )
    behaviors = (
        f"{g1}\t{u1}\t11/11/2099 9:00:00 AM\t{n3}\t{n1}-1 {n2}-0\n"
        f"{g2}\t{u1}\t11/12/2099 9:00:00 AM\t{n3} {n1}\t{n2}-1 {n3}-0\n"
        f"{g3}\t{u2}\t11/11/2099 9:00:00 AM\t\t{n1}-0 {n2}-0 {n3}-1\n"
    )
    (tmp_path / "news.tsv").write_text(news)
    (tmp_path / "behaviors.tsv").write_text(behaviors)

    new_df = pd.read_parquet(_run(spark, tmp_path))
    new = Counter(zip(new_df.group_id, new_df.article_id, new_df.label, strict=True))

    db = SessionLocal()
    try:
        db.execute(text("SELECT 1"))
    except OperationalError:
        db.close()
        pytest.skip("Postgres not reachable")
    try:
        _, article_ids = ingest_news(db, tmp_path / "news.tsv")
        ingest_behaviors(db, tmp_path / "behaviors.tsv", article_ids)
        old_rows = [r for r in build_rows(db, limit=100) if r.group_id in {g1, g2, g3}]
        external = {
            a.id: a.external_id
            for a in db.scalars(select(Article).where(Article.external_id.in_([n1, n2, n3])))
        }
        old = Counter((r.group_id, external[r.article_id], r.label) for r in old_rows)
    finally:
        db.rollback()
        user_ids = select(User.id).where(User.external_id.in_([u1, u2]))
        db.execute(delete(UserEvent).where(UserEvent.user_id.in_(user_ids)))
        db.execute(delete(User).where(User.external_id.in_([u1, u2])))
        db.execute(delete(Article).where(Article.external_id.in_([n1, n2, n3])))
        db.commit()
        db.close()

    assert old, "old pipeline produced no rows for the fixture"
    assert new == old


def _run(spark: SparkSession, tmp_path: Path) -> Path:
    out = tmp_path / "out"
    run(spark, tmp_path / "news.tsv", tmp_path / "behaviors.tsv", out)
    return out
