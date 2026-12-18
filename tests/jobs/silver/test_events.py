"""The silver job's inputs, on local tables: which bronze rows it reads, which ERP snapshot."""

from datetime import date, datetime

import pytest

from sales_pipeline.jobs.silver.events import events_since, read_bronze, read_latest_snapshot

ROWS = [
    # (event_id, event_time, _landing_date)
    # Arrived before it happened: impossible, but it shows that older arrival days are not
    # read at all
    ("old", datetime(2026, 12, 9, 12, 0), date(2026, 12, 8)),
    # An event of an older day that arrived just after midnight
    ("late", datetime(2026, 12, 8, 23, 59, 59, 999000), date(2026, 12, 9)),
    ("first", datetime(2026, 12, 9, 0, 0), date(2026, 12, 9)),
    ("today", datetime(2026, 12, 10, 15, 0), date(2026, 12, 10)),
    # No event_time (an unreadable line, or the field missing)
    ("no-time", None, date(2026, 12, 10)),
    ("old-no-time", None, date(2026, 12, 8)),
]
ROWS_DDL = "event_id string, event_time timestamp, _landing_date date"


def test_read_bronze_reads_every_row_of_the_recent_arrival_days(spark, tmp_path):
    source = str(tmp_path / "events")
    spark.createDataFrame(ROWS, ROWS_DDL).write.partitionBy("_landing_date").parquet(source)

    bronze = read_bronze(spark, source, first_day=date(2026, 12, 9))

    # Whatever their event time: the quarantine rebuilds these arrival days
    assert sorted(row.event_id for row in bronze.collect()) == [
        "first",
        "late",
        "no-time",
        "today",
    ]


def test_events_since_keeps_the_events_of_the_recent_days(spark):
    bronze = spark.createDataFrame(ROWS, ROWS_DDL)

    events = events_since(bronze, first_day=date(2026, 12, 9))

    # Not the late event of an older day, nor the rows without an event time
    assert sorted(row.event_id for row in events.collect()) == ["first", "old", "today"]


def test_read_bronze_of_an_empty_bronze_is_none(spark, tmp_path):
    assert read_bronze(spark, str(tmp_path / "events"), first_day=date(2026, 12, 9)) is None


def test_read_latest_snapshot_reads_only_the_latest_day(spark, tmp_path):
    source = str(tmp_path / "products")
    spark.createDataFrame(
        [(1, 10, date(2026, 12, 9)), (1, 11, date(2026, 12, 10)), (2, 20, date(2026, 12, 10))],
        "product_id bigint, category_id bigint, _snapshot_date date",
    ).write.partitionBy("_snapshot_date").parquet(source)

    snapshot = read_latest_snapshot(spark, source)

    assert sorted((row.product_id, row.category_id) for row in snapshot.collect()) == [
        (1, 11),
        (2, 20),
    ]


def test_read_latest_snapshot_without_any_fails(spark, tmp_path):
    with pytest.raises(FileNotFoundError, match="run the bronze.erp job first"):
        read_latest_snapshot(spark, str(tmp_path / "products"))


def test_read_bronze_of_a_bronze_without_data_files_is_none(spark, tmp_path):
    # What a first bronze run with no landing lines in its window leaves: only _SUCCESS
    source = str(tmp_path / "events")
    spark.createDataFrame([], ROWS_DDL).write.partitionBy("_landing_date").parquet(source)

    assert read_bronze(spark, source, first_day=date(2026, 12, 9)) is None
