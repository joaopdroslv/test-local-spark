"""Silver events from bronze rows: which rows are kept, which copy of a duplicate, the columns;
then the enrichment: the ERP's category, category levels, clean text, the hashed user."""

import hashlib
from datetime import date, datetime
from decimal import Decimal

import pytest
from chispa import assert_df_equality

from sales_pipeline.transforms.silver import enrich_events, to_silver_events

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
    "_raw": '{"event_id": "2019-Oct:17", "price": 130.76}',  # silver checks its price token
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

    assert_silver(actual=to_silver_events(make_bronze({})), expected=silver_rows(spark, {}))


def test_rows_failing_the_quality_checks_are_dropped(spark, make_bronze):

    # Each a different event (its own product), so dropping it is not deduplication; one
    # row per kind of rule (every rule is tested in tests/quality/test_checks.py)
    bronze = make_bronze(
        {},
        # A value of the wrong type: nulled by the parse, the row flagged
        {"event_id": "2019-Oct:18", "product_id": None, "_is_corrupt": True},
        {"event_id": None, "product_id": 2},
        {"event_id": "2019-Oct:19", "event_time": None, "product_id": 3},
        {"event_id": "2019-Oct:20", "event_type": "click", "product_id": 4},
        {"event_id": "2019-Oct:21", "price": Decimal("-1.00"), "product_id": 5},
        # Parsed as 1250.00: only the raw line tells
        {
            "event_id": "2019-Oct:22",
            "price": Decimal("1250.00"),
            "_raw": '{"price": "12,50"}',
            "product_id": 6,
        },
        {"event_id": "2019-Oct:23", "sent_at": datetime(2026, 12, 10, 23, 58), "product_id": 7},
    )

    assert_silver(actual=to_silver_events(bronze), expected=silver_rows(spark, {}))


def test_a_re_sent_event_is_kept_once_from_its_first_delivery(spark, make_bronze):

    resent = {"sent_at": datetime(2026, 12, 11, 0, 1), "_source_file": RESENT_BATCH}
    # The re-sent copy first: the order rows arrive in must not matter
    bronze = make_bronze(resent, {})

    assert_silver(actual=to_silver_events(bronze), expected=silver_rows(spark, {}))


def test_a_re_sent_event_with_a_new_event_time_is_still_the_same_event(spark, make_bronze):

    # After a crash the producer re-sends from its saved position on a new replay clock:
    # same event_id, later event_time. Only the event_id tells it is the same event
    resent = {
        "event_time": datetime(2026, 12, 11, 0, 0, 40),
        "sent_at": datetime(2026, 12, 11, 0, 1),
        "_source_file": RESENT_BATCH,
    }
    bronze = make_bronze(resent, {})

    assert_silver(actual=to_silver_events(bronze), expected=silver_rows(spark, {}))


def test_identical_source_rows_are_kept_once_whatever_their_event_id(spark, make_bronze):

    bronze = make_bronze(
        {"event_id": "2019-Oct:18"},
        {},
        {"event_id": "2019-Oct:19"},
    )

    # Delivered together: the smallest event_id is kept
    assert_silver(actual=to_silver_events(bronze), expected=silver_rows(spark, {}))


def test_of_identical_source_rows_the_first_delivered_is_kept(spark, make_bronze):

    later = {"sent_at": datetime(2026, 12, 11, 0, 1), "_source_file": RESENT_BATCH}
    bronze = make_bronze(later, {"event_id": "2019-Oct:18"})

    assert_silver(
        actual=to_silver_events(bronze), expected=silver_rows(spark, {"event_id": "2019-Oct:18"})
    )


def test_identical_rows_with_nulls_are_duplicates_too(spark, make_bronze):

    no_codes = {"category_code": None, "brand": None, "user_session": None}
    bronze = make_bronze(no_codes, no_codes | {"event_id": "2019-Oct:18"})

    assert_silver(actual=to_silver_events(bronze), expected=silver_rows(spark, no_codes))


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
        actual=to_silver_events(make_bronze({}, other)),
        expected=silver_rows(spark, {}, other),
    )


# --- enrich_events ---------------------------------------------------------------------

SALT = "test-salt"
ENRICHED_DDL = (
    "event_id string, event_time timestamp, event_type string, product_id bigint, "
    "category_id bigint, category_code string, category_l1 string, category_l2 string, "
    "category_l3 string, category_l4 string, brand string, price decimal(10,2), "
    "user_hash string, user_session string, sent_at timestamp, "
    "_source_file string, event_date date"
)
ENRICHED_COLUMNS = [field.split()[0] for field in ENRICHED_DDL.split(", ")]

# The ERP snapshot: products and their (first seen) category
ERP_PRODUCTS = [(1004856, 10), (2, 20), (3, 30)]
ERP_CATEGORIES = [
    (10, "electronics.smartphone"),
    (20, None),
    (30, "electronics.audio.music_tools.piano"),
]


def user_hash(user_id):

    return hashlib.sha256(f"{SALT}{user_id}".encode()).hexdigest()


# DEFAULT_ROW enriched: its product's category in the ERP (10), not the event's own
DEFAULT_ENRICHED = DEFAULT_ROW | {
    "event_date": date(2026, 12, 10),
    "category_id": 10,
    "category_code": "electronics.smartphone",
    "category_l1": "electronics",
    "category_l2": "smartphone",
    "category_l3": None,
    "category_l4": None,
    "user_hash": user_hash(543272936),
}


@pytest.fixture
def enrich(spark):
    """enrich_events over silver rows (partial dicts over DEFAULT_ROW) and the ERP above."""

    products = spark.createDataFrame(ERP_PRODUCTS, "product_id bigint, category_id bigint")
    categories = spark.createDataFrame(ERP_CATEGORIES, "category_id bigint, category_code string")

    def run(*overrides):

        return enrich_events(
            events=silver_rows(spark, *overrides),
            products=products,
            categories=categories,
            user_hash_salt=SALT,
        )

    return run


def enriched_rows(spark, *overrides):

    rows = [
        tuple((DEFAULT_ENRICHED | override)[name] for name in ENRICHED_COLUMNS)
        for override in overrides
    ]
    return spark.createDataFrame(rows, ENRICHED_DDL)


def test_the_category_comes_from_the_erp_not_from_the_event(spark, enrich):

    # The event says what December's reclassification says (TODO 4.4); the ERP keeps the
    # category the product was first seen with
    december = {"category_id": 2053013555631882999, "category_code": "sport.bicycle"}

    assert_silver(actual=enrich(december, {}), expected=enriched_rows(spark, {}, {}))


def test_an_erp_category_without_a_code_leaves_the_code_empty(spark, enrich):

    # The event has a code (December gives codes to products that had none): not used
    no_code = {
        "category_id": 20,
        "category_code": None,
        "category_l1": None,
        "category_l2": None,
    }

    assert_silver(
        actual=enrich({"product_id": 2}), expected=enriched_rows(spark, {"product_id": 2} | no_code)
    )


def test_a_product_the_erp_does_not_know_keeps_the_events_category(spark, enrich):

    unknown = {"product_id": 99, "category_id": 7, "category_code": " Kids.Toys "}

    assert_silver(
        actual=enrich(unknown),
        expected=enriched_rows(
            spark,
            unknown | {"category_code": "kids.toys", "category_l1": "kids", "category_l2": "toys"},
        ),
    )


def test_the_category_code_is_split_into_levels(spark, enrich):

    piano = {
        "category_id": 30,
        "category_code": "electronics.audio.music_tools.piano",
        "category_l1": "electronics",
        "category_l2": "audio",
        "category_l3": "music_tools",
        "category_l4": "piano",
    }

    assert_silver(
        actual=enrich({"product_id": 3}), expected=enriched_rows(spark, {"product_id": 3} | piano)
    )


@pytest.mark.parametrize(
    ("brand", "clean"),
    [(" Samsung ", "samsung"), ("", None), ("   ", None), (None, None)],
)
def test_the_brand_is_trimmed_lowercase_and_null_when_empty(spark, enrich, brand, clean):

    assert_silver(actual=enrich({"brand": brand}), expected=enriched_rows(spark, {"brand": clean}))


def test_the_user_id_is_replaced_by_its_salted_hash(spark, enrich):

    # sha256(salt + user_id): the same user always gets the same hash, another user another
    other = {"event_id": "2019-Oct:18", "user_id": 1}

    assert_silver(
        actual=enrich({}, other, {"event_id": "2019-Oct:19"}),
        expected=enriched_rows(
            spark,
            {},
            {"event_id": "2019-Oct:18", "user_hash": user_hash(1)},
            {"event_id": "2019-Oct:19"},
        ),
    )
