"""Bronze rows from landing lines: parsed fields, the raw line, the corrupt flag, lineage."""

import json
from datetime import date, datetime
from decimal import Decimal

import pytest
from chispa import assert_df_equality
from pyspark.sql import functions as F

from sales_pipeline.transforms.bronze import to_bronze

LINES_DDL = "value string, date date, hour int, _source_file string"
BRONZE_DDL = (
    "event_id string, event_time timestamp, event_type string, product_id bigint, "
    "category_id bigint, category_code string, brand string, price decimal(10,2), "
    "user_id bigint, user_session string, sent_at timestamp, "
    "_raw string, _is_corrupt boolean, _source_file string, _landing_date date, "
    "_landing_hour int, _ingested_at timestamp"
)
EVENT = {
    "event_id": "2019-Oct:17",
    "event_time": "2026-12-10T15:39:51.250Z",
    "event_type": "view",
    "product_id": 1004856,
    "category_id": 2053013555631882655,
    "category_code": "electronics.smartphone",
    "brand": "samsung",
    "price": 130.76,
    "user_id": 543272936,
    "user_session": None,
    "sent_at": "2026-12-10T15:40:00.000Z",
}
FILE = "s3a://landing/events/date=2026-12-10/hour=15/batch-20261210T154000Z-000001.jsonl.gz"


@pytest.fixture
def bronze_of(spark):
    """to_bronze over the given lines, all from FILE, ingested at a fixed time."""

    def run(*lines):

        df = spark.createDataFrame(
            [(line, date(2026, 12, 10), 15, FILE) for line in lines], LINES_DDL
        )
        return to_bronze(lines=df, ingested_at=F.lit("2026-12-10 16:00:00").cast("timestamp"))

    return run


def expected_rows(spark, *rows):
    """Bronze rows: the event's fields as SQL literals, then _raw and _is_corrupt."""

    return spark.createDataFrame(
        [
            (*fields, raw, corrupt, FILE, date(2026, 12, 10), 15, None)
            for *fields, raw, corrupt in rows
        ],
        BRONZE_DDL,
    ).withColumn("_ingested_at", F.lit("2026-12-10 16:00:00").cast("timestamp"))


def parsed_fields(event_id="2019-Oct:17", product_id=1004856, price="130.76"):

    return (
        event_id,
        datetime(2026, 12, 10, 15, 39, 51, 250000),  # session time zone: UTC
        "view",
        product_id,
        2053013555631882655,
        "electronics.smartphone",
        "samsung",
        Decimal(price) if price is not None else None,
        543272936,
        None,
        datetime(2026, 12, 10, 15, 40),
    )


def test_a_valid_line_is_parsed_and_kept_as_received(spark, bronze_of):

    line = json.dumps(EVENT)

    assert_df_equality(
        bronze_of(line),
        expected_rows(spark, (*parsed_fields(), line, False)),
        ignore_nullable=True,
    )


def test_a_line_that_is_not_json_keeps_its_row(spark, bronze_of):

    line = '{"event_id": "2019-Oct:17", "event_time": '  # cut off

    assert_df_equality(
        bronze_of(line),
        expected_rows(spark, (*[None] * 11, line, True)),
        ignore_nullable=True,
    )


def test_a_value_of_the_wrong_type_is_null_and_flags_the_row(spark, bronze_of):

    line = json.dumps(EVENT | {"product_id": "abc"})

    assert_df_equality(
        bronze_of(line),
        expected_rows(spark, (*parsed_fields(product_id=None), line, True)),
        ignore_nullable=True,
    )


def test_unknown_fields_stay_in_the_raw_line(spark, bronze_of):

    line = json.dumps(EVENT | {"coupon": "XMAS10"})

    assert_df_equality(
        bronze_of(line),
        expected_rows(spark, (*parsed_fields(), line, False)),
        ignore_nullable=True,
    )


def test_a_comma_decimal_price_is_coerced_not_flagged(spark, bronze_of):

    # Spark's JSON parsing turns "12,50" into 1250.00 without complaint: bronze can't see
    # it, which is why the quality checks validate money on `_raw` (TODO 6.4)
    line = json.dumps(EVENT | {"price": "12,50"})

    assert_df_equality(
        bronze_of(line),
        expected_rows(spark, (*parsed_fields(price="1250.00"), line, False)),
        ignore_nullable=True,
    )


def test_an_empty_line_is_corrupt(spark, bronze_of):

    assert_df_equality(
        bronze_of(""),
        expected_rows(spark, (*[None] * 11, "", True)),
        ignore_nullable=True,
    )
