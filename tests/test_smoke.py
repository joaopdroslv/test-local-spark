"""Smoke test: the test setup itself works (JVM, SparkSession fixture, chispa)."""

from chispa import assert_df_equality


def test_spark_session_runs_a_query(spark):

    df = spark.createDataFrame([(1, "a"), (2, "b"), (3, "c")], "id int, value string")

    result = df.filter("id >= 2")

    expected = spark.createDataFrame([(2, "b"), (3, "c")], "id int, value string")
    assert_df_equality(result, expected)


def test_spark_session_uses_test_settings(spark):

    assert spark.sparkContext.master == "local[1]"
    assert spark.conf.get("spark.sql.shuffle.partitions") == "1"
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
