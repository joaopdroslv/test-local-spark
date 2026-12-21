"""The silver job's inputs, on local tables: which bronze rows it reads, which ERP snapshot;
and the reconciliation of what it read with what it wrote."""

import logging
from datetime import date, datetime
from decimal import Decimal

import pytest

from sales_pipeline import lake
from sales_pipeline.jobs.silver.events import (
    counted_arrivals,
    counted_events,
    events_since,
    read_bronze,
    read_latest_snapshot,
    reconcile_rows,
)
from sales_pipeline.quality.checks import to_quarantine
from sales_pipeline.quality.reconciliation import ReconciliationError
from sales_pipeline.transforms.silver import to_silver_events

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

    bronze = read_bronze(spark=spark, source=source, first_day=date(2026, 12, 9))

    # Whatever their event time: the quarantine rebuilds these arrival days
    assert sorted(row.event_id for row in bronze.collect()) == [
        "first",
        "late",
        "no-time",
        "today",
    ]


def test_events_since_keeps_the_events_of_the_recent_days(spark):

    bronze = spark.createDataFrame(ROWS, ROWS_DDL)

    events = events_since(bronze=bronze, first_day=date(2026, 12, 9))

    # Not the late event of an older day, nor the rows without an event time
    assert sorted(row.event_id for row in events.collect()) == ["first", "old", "today"]


def test_read_bronze_of_an_empty_bronze_is_none(spark, tmp_path):

    assert (
        read_bronze(spark=spark, source=str(tmp_path / "events"), first_day=date(2026, 12, 9))
        is None
    )


def test_read_latest_snapshot_reads_only_the_latest_day(spark, tmp_path):

    source = str(tmp_path / "products")
    spark.createDataFrame(
        [(1, 10, date(2026, 12, 9)), (1, 11, date(2026, 12, 10)), (2, 20, date(2026, 12, 10))],
        "product_id bigint, category_id bigint, _snapshot_date date",
    ).write.partitionBy("_snapshot_date").parquet(source)

    snapshot = read_latest_snapshot(spark=spark, source=source)

    assert sorted((row.product_id, row.category_id) for row in snapshot.collect()) == [
        (1, 11),
        (2, 20),
    ]


def test_read_latest_snapshot_without_any_fails(spark, tmp_path):

    with pytest.raises(FileNotFoundError, match="run the bronze.erp job first"):
        read_latest_snapshot(spark=spark, source=str(tmp_path / "products"))


def test_read_bronze_of_a_bronze_without_data_files_is_none(spark, tmp_path):

    # What a first bronze run with no landing lines in its window leaves: only _SUCCESS
    source = str(tmp_path / "events")
    spark.createDataFrame([], ROWS_DDL).write.partitionBy("_landing_date").parquet(source)

    assert read_bronze(spark=spark, source=source, first_day=date(2026, 12, 9)) is None


BRONZE_DDL = (
    "event_id string, event_time timestamp, event_type string, product_id bigint, "
    "category_id bigint, category_code string, brand string, price decimal(10,2), "
    "user_id bigint, user_session string, sent_at timestamp, "
    "_raw string, _is_corrupt boolean, _source_file string, _landing_date date"
)

# A valid bronze row of an event of the window (first day: the 9th)
VALID_ROW = {
    "event_id": "2019-Oct:17",
    "event_time": datetime(2026, 12, 9, 10, 0),
    "event_type": "view",
    "product_id": 1004856,
    "category_id": 2053013555631882655,
    "category_code": "electronics.smartphone",
    "brand": "samsung",
    "price": Decimal("130.76"),
    "user_id": 543272936,
    "user_session": "8187d148-3c41-46d4-b0c0-9c08cd9dc564",
    "sent_at": datetime(2026, 12, 9, 10, 0, 5),
    "_raw": '{"price": 130.76}',  # the checks read the price token here
    "_is_corrupt": False,
    "_source_file": "batch-1",
    "_landing_date": date(2026, 12, 9),
}


@pytest.fixture
def make_arrivals(spark):
    """Bronze rows of the arrival days read, from partial dicts over VALID_ROW."""

    fields = [field.split()[0] for field in BRONZE_DDL.split(", ")]

    def make(*overrides):

        rows = [tuple((VALID_ROW | override)[name] for name in fields) for override in overrides]
        return spark.createDataFrame(rows, BRONZE_DDL)

    return make


@pytest.fixture
def arrivals(make_arrivals):
    """Bronze rows of the arrival days read, one of each kind the reconciliation counts."""

    late_time = datetime(2026, 12, 8, 23, 59)
    return make_arrivals(
        {},  # valid, of the window: silver
        {"_source_file": "batch-2", "sent_at": datetime(2026, 12, 9, 11, 0)},  # re-sent
        # Valid, at the very start of the window: silver, not older
        {"event_id": "2019-Oct:21", "event_time": datetime(2026, 12, 9, 0, 0)},
        {"event_id": "2019-Oct:18", "event_type": "click"},  # quarantined, of the window
        # Valid, of an older event day, arrived after midnight: left out
        {"event_id": "2019-Oct:19", "event_time": late_time, "sent_at": late_time},
        # Quarantined, of an older event day
        {"event_id": "2019-Oct:20", "event_time": late_time, "price": Decimal("-1")},
        {"event_id": None, "event_time": None, "_is_corrupt": True},  # quarantined, no time
    )


def write_like_the_job(spark, tmp_path, arrivals, first_day):
    """What main() does with the arrivals, without the ERP: the two writes, counted, then
    read back."""

    counted, events_seen = counted_events(events_since(bronze=arrivals, first_day=first_day))
    silver = to_silver_events(counted)
    lake.overwrite_partitions(df=silver, uri=str(tmp_path / "silver"), column="event_date")
    all_arrivals, arrivals_seen = counted_arrivals(arrivals=arrivals, first_day=first_day)
    quarantine = to_quarantine(all_arrivals)
    lake.overwrite_partitions(
        df=quarantine, uri=str(tmp_path / "quarantine"), column="_landing_date"
    )
    written = lake.read_back(
        spark=spark,
        uri=str(tmp_path / "silver"),
        schema=silver.schema,
        column="event_date",
        first=first_day,
    )
    quarantined = lake.read_back(
        spark=spark,
        uri=str(tmp_path / "quarantine"),
        schema=quarantine.schema,
        column="_landing_date",
        first=first_day,
    )
    return arrivals_seen, events_seen, written, quarantined


def test_the_counts_are_those_of_the_rows_the_writes_read(spark, tmp_path, arrivals):

    arrivals_seen, events_seen, written, quarantined = write_like_the_job(
        spark=spark, tmp_path=tmp_path, arrivals=arrivals, first_day=date(2026, 12, 9)
    )

    assert arrivals_seen.get == {"rows": 7, "older": 1}
    assert events_seen.get == {"valid": 3}  # both copies: deduplication comes after
    assert (written.count(), quarantined.count()) == (2, 3)


def test_the_rows_read_are_reconciled_with_the_rows_written(spark, tmp_path, arrivals, caplog):

    counts = write_like_the_job(
        spark=spark, tmp_path=tmp_path, arrivals=arrivals, first_day=date(2026, 12, 9)
    )

    with caplog.at_level(logging.INFO, logger="sales_pipeline.quality.reconciliation"):
        reconcile_rows(*counts)

    assert caplog.messages == [
        "Reconciled 7 bronze rows read = 3 quarantined + 1 valid of older event days (left out)"
        " + 3 valid of the window",
        "Reconciled 3 valid rows of the window = 2 silver events + 1 duplicates (left out)",
    ]


def test_a_row_missing_from_the_quarantine_fails_the_reconciliation(spark, tmp_path, arrivals):

    arrivals_seen, events_seen, written, quarantined = write_like_the_job(
        spark=spark, tmp_path=tmp_path, arrivals=arrivals, first_day=date(2026, 12, 9)
    )

    with pytest.raises(ReconciliationError, match=r"\+1 rows unaccounted for"):
        reconcile_rows(
            arrivals_seen=arrivals_seen,
            events_seen=events_seen,
            written=written,
            quarantined=quarantined.limit(2),
        )


def test_rows_multiplied_in_silver_fail_the_reconciliation(spark, tmp_path, arrivals):

    arrivals_seen, events_seen, written, quarantined = write_like_the_job(
        spark=spark, tmp_path=tmp_path, arrivals=arrivals, first_day=date(2026, 12, 9)
    )

    # Like a join on a duplicated key: four rows out of three valid ones
    with pytest.raises(ReconciliationError, match="gave 1 rows more than read"):
        reconcile_rows(
            arrivals_seen=arrivals_seen,
            events_seen=events_seen,
            written=written.union(written),
            quarantined=quarantined,
        )


def test_the_counts_survive_an_empty_quarantine(spark, tmp_path, make_arrivals):

    # Every row valid, the usual case: the quarantine write has no rows. With Spark's
    # adaptive execution, an empty result replaced the query by an empty relation, and the
    # counts of the rows read with it (`get` failed: build_spark turns that rule off)
    arrivals = make_arrivals({}, {"event_id": "2019-Oct:21"})

    arrivals_seen, events_seen, written, quarantined = write_like_the_job(
        spark=spark, tmp_path=tmp_path, arrivals=arrivals, first_day=date(2026, 12, 9)
    )

    assert arrivals_seen.get == {"rows": 2, "older": 0}
    assert events_seen.get == {"valid": 2}
    assert quarantined.count() == 0
