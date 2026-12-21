"""Profiling of the REES46 source: each function on a tiny hand-built raw DataFrame."""

from collections.abc import Callable
from datetime import datetime
from decimal import Decimal
from typing import Any

import pytest
from chispa import assert_df_equality
from pyspark.sql import DataFrame, SparkSession

from sales_pipeline.tools.profile_source.profile import (
    column_profile,
    duplicate_rows,
    file_summary,
    parse_events,
    price_stats,
    time_order,
    top_values,
)
from sales_pipeline.tools.profile_source.source import REES46_COLUMNS

# A plausible view event, as text, the way the CSV reader gives it (REES46_CSV_SCHEMA),
# plus the file it came from (added by the job at read time)
DEFAULT_EVENT: dict[str, Any] = {
    "event_time": "2019-10-01 10:00:00 UTC",
    "event_type": "view",
    "product_id": "1004856",
    "category_id": "2053013555631882655",
    "category_code": "electronics.smartphone",
    "brand": "samsung",
    "price": "130.76",
    "user_id": "543272936",
    "user_session": "8187d148-3c41-46d4-b0c0-9c08cd9dc564",
    "file": "2019-Oct.csv.gz",
}
RAW_COLUMNS = [*REES46_COLUMNS, "file", "row_id"]
RAW_DDL = ", ".join(f"{name} string" for name in REES46_COLUMNS) + ", file string, row_id long"


@pytest.fixture
def make_raw(spark: SparkSession) -> Callable[..., DataFrame]:
    """Raw events from partial dicts over DEFAULT_EVENT; row_id is the position in the call."""

    def _make(*overrides: dict[str, Any]) -> DataFrame:

        rows = [
            {**DEFAULT_EVENT, "row_id": row_id, **override}
            for row_id, override in enumerate(overrides)
        ]
        return spark.createDataFrame([tuple(r[c] for c in RAW_COLUMNS) for r in rows], RAW_DDL)

    return _make


def test_parse_events_types_values_and_nulls_invalid_ones(spark, make_raw):

    raw = make_raw(
        {},
        # no time zone, not a number, decimal comma
        {"event_time": "2019-10-01 10:00:00", "product_id": "abc", "price": "12,50"},
    )

    result = parse_events(raw).select("event_time", "product_id", "category_id", "price", "user_id")

    expected = spark.createDataFrame(
        [
            (datetime(2019, 10, 1, 10), 1004856, 2053013555631882655, Decimal("130.76"), 543272936),
            (None, None, 2053013555631882655, None, 543272936),
        ],
        "event_time timestamp, product_id long, category_id long, price decimal(10,2), "
        "user_id long",
    )
    assert_df_equality(result, expected, ignore_nullable=True)


def test_file_summary_counts_event_types_and_time_range_per_file(spark, make_raw):

    raw = make_raw(
        {"event_time": "2019-10-01 00:00:05 UTC"},
        {"event_time": "2019-10-31 23:59:59 UTC", "event_type": "purchase"},
        {"event_time": "2019-11-02 08:00:00 UTC", "event_type": "cart", "file": "2019-Nov.csv.gz"},
    )

    result = file_summary(parse_events(raw))

    expected = spark.createDataFrame(
        [
            (
                "2019-Oct.csv.gz",
                2,
                1,
                0,
                0,
                1,
                datetime(2019, 10, 1, 0, 0, 5),
                datetime(2019, 10, 31, 23, 59, 59),
            ),
            ("2019-Nov.csv.gz", 1, 0, 1, 0, 0, datetime(2019, 11, 2, 8), datetime(2019, 11, 2, 8)),
        ],
        "file string, rows long, view long, cart long, remove_from_cart long, "
        "purchase long, first_event timestamp, last_event timestamp",
    )
    assert_df_equality(result, expected, ignore_nullable=True)


def test_time_order_flags_rows_placed_before_an_earlier_second(spark, make_raw):

    raw = make_raw(
        # sorted file; two rows in the same second, any order between them is fine
        {"file": "a", "event_time": "2019-10-01 10:00:01 UTC"},
        {"file": "a", "event_time": "2019-10-01 10:00:01 UTC"},
        {"file": "a", "event_time": "2019-10-01 10:00:02 UTC"},
        # 10:00:02 comes after 10:00:03 in the file
        {"file": "b", "event_time": "2019-10-01 10:00:01 UTC"},
        {"file": "b", "event_time": "2019-10-01 10:00:03 UTC"},
        {"file": "b", "event_time": "2019-10-01 10:00:02 UTC"},
    )

    result = time_order(parse_events(raw))

    expected = spark.createDataFrame(
        [("a", 2, 0), ("b", 3, 1)],
        "file string, distinct_seconds long, out_of_order_seconds long",
    )
    assert_df_equality(result, expected, ignore_nullable=True)


def test_column_profile_counts_nulls_and_invalid_values(spark, make_raw):

    raw = make_raw(
        {},
        {"brand": None, "category_code": None},
        {"price": "12,50", "event_type": "click", "user_session": "not-a-uuid"},
        {"price": "-1.00", "user_id": None},
    )

    result = column_profile(raw).drop("approx_distinct")  # an estimate: not pinned here

    expected = spark.createDataFrame(
        [
            ("event_time", 0, 0.0, 0),
            ("event_type", 0, 0.0, 1),
            ("product_id", 0, 0.0, 0),
            ("category_id", 0, 0.0, 0),
            ("category_code", 1, 25.0, None),  # free text: no validity rule
            ("brand", 1, 25.0, None),
            ("price", 0, 0.0, 2),  # decimal comma, negative
            ("user_id", 1, 25.0, 0),  # a null is a null, not an invalid value
            ("user_session", 0, 0.0, 1),
        ],
        "column string, nulls long, null_pct double, invalid long",
    )
    assert_df_equality(result, expected, ignore_nullable=True)


def test_duplicate_rows_counts_exact_copies_ignoring_file_position(spark, make_raw):

    copy = {"user_id": "1"}
    raw = make_raw(copy, copy, copy, {"user_id": "2"}, {"user_id": "2"}, {"user_id": "3"})

    result = duplicate_rows(raw)

    expected = spark.createDataFrame(
        [(2, 3, 3)], "rows_with_copies long, extra_copies long, max_copies long"
    )
    assert_df_equality(result, expected, ignore_nullable=True)


def test_duplicate_rows_is_zero_without_copies(spark, make_raw):

    result = duplicate_rows(make_raw({"user_id": "1"}, {"user_id": "2"}))

    expected = spark.createDataFrame(
        [(0, 0, 0)], "rows_with_copies long, extra_copies long, max_copies long"
    )
    assert_df_equality(result, expected, ignore_nullable=True)


def test_price_stats_per_event_type(spark, make_raw):

    raw = make_raw(
        {"price": "0.00"},
        {"price": "10.00"},
        {"price": "20.00"},
        {"price": "5.00", "event_type": "purchase"},
    )

    result = price_stats(parse_events(raw)).select("event_type", "zero", "min", "p50", "max")

    expected = spark.createDataFrame(
        [
            ("purchase", 0, Decimal("5.00"), Decimal("5.00"), Decimal("5.00")),
            ("view", 1, Decimal("0.00"), Decimal("10.00"), Decimal("20.00")),
        ],
        "event_type string, zero long, min decimal(10,2), p50 decimal(10,2), max decimal(10,2)",
    )
    assert_df_equality(result, expected, ignore_nullable=True)


def test_top_values_ranks_by_events_with_share_of_all_events(spark, make_raw):

    raw = make_raw(
        {"user_id": "7"},
        {"user_id": "7"},
        {"user_id": "7"},
        {"user_id": "8"},
        {"user_id": "8"},
        {"user_id": "9"},
    )

    result = top_values(events=parse_events(raw), column="user_id", n=2)

    expected = spark.createDataFrame(
        [(7, 3, 50.0), (8, 2, 33.333)], "user_id long, events long, pct double"
    )
    assert_df_equality(result, expected, ignore_nullable=True)
