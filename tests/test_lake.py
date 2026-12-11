"""Lake helpers, on local folders (the same Hadoop FileSystem layer as s3a://)."""

from datetime import date

from chispa import assert_df_equality

from sales_pipeline import lake

DDL = "event_id string, day date"


def test_overwrite_partitions_replaces_only_the_partitions_written(spark, tmp_path):
    target = str(tmp_path / "table")
    first_run = [("a", date(2026, 12, 1)), ("b", date(2026, 12, 10)), ("c", date(2026, 12, 10))]
    lake.overwrite_partitions(spark.createDataFrame(first_run, DDL), target, "day")

    # The next run has only Dec 10 (e.g. Dec 1 expired from landing), with another content
    next_run = [("d", date(2026, 12, 10)), ("e", date(2026, 12, 10))]
    lake.overwrite_partitions(spark.createDataFrame(next_run, DDL), target, "day")

    assert_df_equality(
        spark.read.parquet(target).orderBy("event_id"),
        spark.createDataFrame([("a", date(2026, 12, 1)), *next_run], DDL),
        ignore_nullable=True,
    )
    assert len(list((tmp_path / "table" / "day=2026-12-10").glob("*.parquet"))) == 1


def test_list_files_and_delete(spark, tmp_path):
    target = str(tmp_path / "table")
    spark.range(3).write.parquet(target)

    files = lake.list_files(spark, target)

    assert any(f.endswith(".parquet") for f in files)
    assert lake.delete(spark, target)
    assert not (tmp_path / "table").exists()
