"""The silver job's inputs, on local tables: which bronze rows it reads, which ERP snapshot."""

from datetime import date, datetime

import pytest

from sales_pipeline.jobs.silver.events import read_bronze, read_latest_snapshot


def test_read_bronze_reads_only_the_events_of_the_recent_days(spark, tmp_path):
    source = str(tmp_path / "events")
    spark.createDataFrame(
        [
            # (event_id, event_time, _landing_date)
            # Arrived before it happened: impossible, but it shows that older arrival days
            # are not read at all
            ("old", datetime(2026, 12, 9, 12, 0), date(2026, 12, 8)),
            # An event of an older day that arrived just after midnight
            ("late", datetime(2026, 12, 8, 23, 59, 59, 999000), date(2026, 12, 9)),
            ("first", datetime(2026, 12, 9, 0, 0), date(2026, 12, 9)),
            ("today", datetime(2026, 12, 10, 15, 0), date(2026, 12, 10)),
            # No event_time (an unreadable line, or the field missing): no day to filter on,
            # read for the quality checks to see; unless it arrived before the window
            ("no-time", None, date(2026, 12, 10)),
            ("old-no-time", None, date(2026, 12, 8)),
        ],
        "event_id string, event_time timestamp, _landing_date date",
    ).write.partitionBy("_landing_date").parquet(source)

    bronze = read_bronze(spark, source, first_day=date(2026, 12, 9))

    assert sorted(row.event_id for row in bronze.collect()) == ["first", "no-time", "today"]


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
