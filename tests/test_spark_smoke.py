import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402


def test_local_spark_session_counts_rows() -> None:
    spark = SparkSession.builder.master("local[1]").appName("smoke").getOrCreate()
    try:
        assert spark.createDataFrame([(1,), (2,), (3,)], ["id"]).count() == 3
    finally:
        spark.stop()
