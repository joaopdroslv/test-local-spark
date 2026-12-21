"""Lake helpers, on local folders (the same Hadoop FileSystem layer as s3a://)."""

from datetime import date
from types import SimpleNamespace

import pytest
from chispa import assert_df_equality
from pyspark.errors import AnalysisException

from sales_pipeline import lake

DDL = "event_id string, day date"


def test_overwrite_partitions_replaces_only_the_partitions_written(spark, tmp_path):

    target = str(tmp_path / "table")
    first_run = [("a", date(2026, 12, 1)), ("b", date(2026, 12, 10)), ("c", date(2026, 12, 10))]
    lake.overwrite_partitions(df=spark.createDataFrame(first_run, DDL), uri=target, column="day")

    # The next run has only Dec 10 (e.g. Dec 1 expired from landing), with another content
    next_run = [("d", date(2026, 12, 10)), ("e", date(2026, 12, 10))]
    lake.overwrite_partitions(df=spark.createDataFrame(next_run, DDL), uri=target, column="day")

    assert_df_equality(
        spark.read.parquet(target).orderBy("event_id"),
        spark.createDataFrame([("a", date(2026, 12, 1)), *next_run], DDL),
        ignore_nullable=True,
    )
    assert len(list((tmp_path / "table" / "day=2026-12-10").glob("*.parquet"))) == 1


def test_list_files_and_delete(spark, tmp_path):

    target = str(tmp_path / "table")
    spark.range(3).write.parquet(target)

    files = lake.list_files(spark=spark, uri=target)

    assert any(f.endswith(".parquet") for f in files)
    assert lake.delete(spark=spark, uri=target)
    assert not (tmp_path / "table").exists()


def test_overwrite_replaces_the_whole_table_with_one_file(spark, tmp_path):

    target = str(tmp_path / "table")
    lake.overwrite(df=spark.createDataFrame([("a", date(2026, 12, 1))], DDL), uri=target)

    next_run = [("b", date(2026, 12, 10)), ("c", date(2026, 12, 11))]
    lake.overwrite(df=spark.createDataFrame(next_run, DDL).repartition(2), uri=target)

    assert_df_equality(
        spark.read.parquet(target).orderBy("event_id"),
        spark.createDataFrame(next_run, DDL),
        ignore_nullable=True,
    )
    assert len(list((tmp_path / "table").glob("*.parquet"))) == 1


def test_read_table_reads_a_table(spark, tmp_path):

    target = str(tmp_path / "table")
    spark.createDataFrame([("a", date(2026, 12, 1))], DDL).write.parquet(target)

    assert [row.event_id for row in lake.read_table(spark=spark, uri=target).collect()] == ["a"]


def test_read_table_without_a_table_is_none(spark, tmp_path):

    assert lake.read_table(spark=spark, uri=str(tmp_path / "table")) is None


def test_read_table_without_data_files_is_none(spark, tmp_path):

    # A write of no rows leaves only _SUCCESS: no schema to read
    target = str(tmp_path / "table")
    spark.createDataFrame([], DDL).write.partitionBy("day").parquet(target)

    assert lake.read_table(spark=spark, uri=target) is None


def test_read_table_raises_other_errors(spark):

    # Any other analysis error is a real problem, not "nothing yet": a stand-in session
    # whose read.parquet fails like a query on a column that doesn't exist
    failing = SimpleNamespace(
        read=SimpleNamespace(parquet=lambda uri: spark.sql("SELECT no_such_column"))
    )

    with pytest.raises(AnalysisException, match="no_such_column"):
        lake.read_table(spark=failing, uri="s3a://bronze/events")


def test_read_back_reads_the_partitions_from_the_first_day_on(spark, tmp_path):

    target = str(tmp_path / "table")
    rows = [("a", date(2026, 12, 8)), ("b", date(2026, 12, 9)), ("c", date(2026, 12, 10))]
    written = spark.createDataFrame(rows, DDL)
    written.write.partitionBy("day").parquet(target)

    back = lake.read_back(
        spark=spark, uri=target, schema=written.schema, column="day", first=date(2026, 12, 9)
    )

    assert sorted(row.event_id for row in back.collect()) == ["b", "c"]
    assert sorted(
        row.event_id
        for row in lake.read_back(spark=spark, uri=target, schema=written.schema).collect()
    ) == [
        "a",
        "b",
        "c",
    ]


def test_read_back_of_a_write_of_no_rows_is_empty(spark, tmp_path):

    target = str(tmp_path / "table")
    written = spark.createDataFrame([], DDL)
    written.write.partitionBy("day").parquet(target)

    back = lake.read_back(
        spark=spark, uri=target, schema=written.schema, column="day", first=date(2026, 12, 9)
    )

    assert back.count() == 0
    assert back.columns == ["event_id", "day"]
