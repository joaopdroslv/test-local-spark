"""Silver events from bronze rows: which rows are kept, which copy of a duplicate, the columns."""

from datetime import date, datetime
from decimal import Decimal

import pytest
from chispa import assert_df_equality

from sales_pipeline.transforms.silver import to_silver_events

BRONZE_DDL = (
    "event_id string, event_time timestamp, event_type string, product_id bigint, "
    "category_id bigint, category_code string, brand string, price decimal(10,2), "
    "user_id bigint, user_session string, sent_at timestamp, "
    "_raw string, _is_corrupt boolean, _source_file string, _landing_date date, "
    "_landing_hour int, _ingested_at timestamp"
)
SILVER_DDL = (
    "event_id string, event_time timestamp, event_type string, product_id bigint, "
    "category_id bigint, category_code string, brand string, price decimal(10,2), "
    "user_id bigint, user_session string, sent_at timestamp, "
    "_source_file string, event_date date"
)
SILVER_COLUMNS = [field.split()[0] for field in SILVER_DDL.split(", ")]

FIRST_BATCH = "s3a://landing/events/date=2026-12-11/hour=00/batch-20261211T000000Z-000001.jsonl.gz"
RESENT_BATCH = "s3a://landing/events/date=2026-12-11/hour=00/batch-20261211T000100Z-000002.jsonl.gz"

# A bronze row of a valid event that happened just before midnight UTC and arrived just after:
# its event_date is the day it happened, the 10th
DEFAULT_ROW = {
    "event_id": "2019-Oct:17",
    "event_time": datetime(2026, 12, 10, 23, 58, 59, 250000),  # session time zone: UTC
    "event_type": "view",
    "product_id": 1004856,
    "category_id": 2053013555631882655,
    "category_code": "electronics.smartphone",
    "brand": "samsung",
    "price": Decimal("130.76"),
    "user_id": 543272936,
    "user_session": "8187d148-3c41-46d4-b0c0-9c08cd9dc564",
    "sent_at": datetime(2026, 12, 11, 0, 0),
    "_raw": "{...}",  # not used by silver
    "_is_corrupt": False,
    "_source_file": FIRST_BATCH,
    "_landing_date": date(2026, 12, 11),
    "_landing_hour": 0,
    "_ingested_at": datetime(2026, 12, 11, 0, 5),
}


@pytest.fixture
def make_bronze(spark):
    """Bronze rows from partial dicts over DEFAULT_ROW."""

    def make(*overrides):
        fields = [field.split()[0] for field in BRONZE_DDL.split(", ")]
        rows = [tuple((DEFAULT_ROW | override)[name] for name in fields) for override in overrides]
        return spark.createDataFrame(rows, BRONZE_DDL)

    return make


def silver_rows(spark, *overrides):
    """Expected silver rows from partial dicts over DEFAULT_ROW (event_date: the 10th)."""
    rows = [
        tuple(
            (DEFAULT_ROW | {"event_date": date(2026, 12, 10)} | override)[name]
            for name in SILVER_COLUMNS
        )
        for override in overrides
    ]
    return spark.createDataFrame(rows, SILVER_DDL)


def assert_silver(actual, expected):
    # to_silver_events promises no order: the write partitions the rows anyway
    assert_df_equality(actual, expected, ignore_nullable=True, ignore_row_order=True)


def test_a_valid_event_keeps_its_fields_and_gets_its_utc_day(spark, make_bronze):
    assert_silver(to_silver_events(make_bronze({})), silver_rows(spark, {}))


def test_rows_without_a_usable_event_are_dropped(spark, make_bronze):
    # Each a different event (its own product), so dropping it is not deduplication
    bronze = make_bronze(
        {},
        # A value of the wrong type: nulled by the parse, the row flagged
        {"event_id": "2019-Oct:18", "product_id": None, "_is_corrupt": True},
        {"event_id": None, "product_id": 2},
        {"event_id": "2019-Oct:19", "event_time": None, "product_id": 3},
    )

    assert_silver(to_silver_events(bronze), silver_rows(spark, {}))


def test_a_re_sent_event_is_kept_once_from_its_first_delivery(spark, make_bronze):
    resent = {"sent_at": datetime(2026, 12, 11, 0, 1), "_source_file": RESENT_BATCH}
    # The re-sent copy first: the order rows arrive in must not matter
    bronze = make_bronze(resent, {})

    assert_silver(to_silver_events(bronze), silver_rows(spark, {}))


def test_a_re_sent_event_with_a_new_event_time_is_still_the_same_event(spark, make_bronze):
    # After a crash the producer re-sends from its saved position on a new replay clock:
    # same event_id, later event_time. Only the event_id tells it is the same event
    resent = {
        "event_time": datetime(2026, 12, 11, 0, 0, 40),
        "sent_at": datetime(2026, 12, 11, 0, 1),
        "_source_file": RESENT_BATCH,
    }
    bronze = make_bronze(resent, {})

    assert_silver(to_silver_events(bronze), silver_rows(spark, {}))


def test_identical_source_rows_are_kept_once_whatever_their_event_id(spark, make_bronze):
    bronze = make_bronze(
        {"event_id": "2019-Oct:18"},
        {},
        {"event_id": "2019-Oct:19"},
    )

    # Delivered together: the smallest event_id is kept
    assert_silver(to_silver_events(bronze), silver_rows(spark, {}))


def test_of_identical_source_rows_the_first_delivered_is_kept(spark, make_bronze):
    later = {"sent_at": datetime(2026, 12, 11, 0, 1), "_source_file": RESENT_BATCH}
    bronze = make_bronze(later, {"event_id": "2019-Oct:18"})

    assert_silver(to_silver_events(bronze), silver_rows(spark, {"event_id": "2019-Oct:18"}))


def test_identical_rows_with_nulls_are_duplicates_too(spark, make_bronze):
    no_codes = {"category_code": None, "brand": None, "user_session": None}
    bronze = make_bronze(no_codes, no_codes | {"event_id": "2019-Oct:18"})

    assert_silver(to_silver_events(bronze), silver_rows(spark, no_codes))


@pytest.mark.parametrize(
    "change",
    [
        {"event_time": datetime(2026, 12, 10, 23, 58, 59, 251000)},
        {"event_type": "cart"},
        {"product_id": 1004857},
        {"category_id": 1},
        {"category_code": None},
        {"brand": "apple"},
        {"price": Decimal("130.77")},
        {"user_id": 1},
        {"user_session": None},
    ],
)
def test_rows_differing_in_any_field_are_different_events(spark, make_bronze, change):
    other = change | {"event_id": "2019-Oct:18"}

    assert_silver(
        to_silver_events(make_bronze({}, other)),
        silver_rows(spark, {}, other),
    )
