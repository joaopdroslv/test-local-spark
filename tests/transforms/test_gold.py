"""Gold tables from silver purchases: their grain, measures and labels."""

from datetime import date, datetime
from decimal import Decimal

import pytest
from chispa import assert_df_equality

from sales_pipeline.transforms.gold import daily_sales

PURCHASES_DDL = (
    "event_id string, event_time timestamp, product_id bigint, category_id bigint, "
    "category_code string, category_l1 string, category_l2 string, category_l3 string, "
    "category_l4 string, brand string, price decimal(10,2), user_hash string, "
    "user_session string, session_id string, seconds_into_session bigint, "
    "viewed_before boolean, carted_before boolean, event_date date"
)
PURCHASES_COLUMNS = [field.split()[0] for field in PURCHASES_DDL.split(", ")]
DAY = date(2026, 12, 10)

# A silver purchase: a samsung smartphone for 130.76 on DAY
DEFAULT_PURCHASE = {
    "event_id": "2019-Oct:17",
    "event_time": datetime(2026, 12, 10, 14, 0),
    "product_id": 1004856,
    "category_id": 10,
    "category_code": "electronics.smartphone",
    "category_l1": "electronics",
    "category_l2": "smartphone",
    "category_l3": None,
    "category_l4": None,
    "brand": "samsung",
    "price": Decimal("130.76"),
    "user_hash": "a1" * 32,
    "user_session": "8187d148-3c41-46d4-b0c0-9c08cd9dc564",
    "session_id": "b2" * 32,
    "seconds_into_session": 60,
    "viewed_before": True,
    "carted_before": False,
    "event_date": DAY,
}

DAILY_SALES_DDL = (
    "sale_date date, category_id bigint, category_code string, category_l1 string, "
    "brand string, purchases bigint, revenue decimal(20,2)"
)


@pytest.fixture
def make_purchases(spark):
    """Silver purchases from partial dicts over DEFAULT_PURCHASE, each with its own event_id."""

    def make(*overrides):
        rows = [
            tuple(
                (DEFAULT_PURCHASE | {"event_id": f"2019-Oct:{n}"} | override)[name]
                for name in PURCHASES_COLUMNS
            )
            for n, override in enumerate(overrides)
        ]
        return spark.createDataFrame(rows, PURCHASES_DDL)

    return make


def test_daily_sales_sums_each_day_category_and_brand(spark, make_purchases):
    phone = "electronics.smartphone"
    purchases = make_purchases(
        {},
        {"price": Decimal("200.00"), "user_hash": "c3" * 32},  # same group, another buyer
        {"brand": "apple", "price": Decimal("999.99")},
        {"category_id": 11, "category_code": "electronics.tablet", "price": Decimal("50.00")},
        # The next day, from an event of the day before
        {"event_date": date(2026, 12, 11), "price": Decimal("1.50")},
    )

    assert_df_equality(
        daily_sales(purchases),
        spark.createDataFrame(
            [
                (DAY, 10, phone, "electronics", "samsung", 2, Decimal("330.76")),
                (DAY, 10, phone, "electronics", "apple", 1, Decimal("999.99")),
                (DAY, 11, "electronics.tablet", "electronics", "samsung", 1, Decimal("50.00")),
                (date(2026, 12, 11), 10, phone, "electronics", "samsung", 1, Decimal("1.50")),
            ],
            DAILY_SALES_DDL,
        ),
        ignore_nullable=True,
        ignore_row_order=True,
    )


def test_daily_sales_labels_what_the_data_does_not_know(make_purchases):
    purchases = make_purchases(
        {"brand": None},
        {"brand": None, "price": Decimal("1.00")},
        # Two categories without a code: one label, still apart
        {"category_id": 20, "category_code": None, "category_l1": None},
        {"category_id": 21, "category_code": None, "category_l1": None},
    )

    rows = daily_sales(purchases).orderBy("category_id", "brand").collect()

    assert [
        (row.category_id, row.category_code, row.category_l1, row.brand, row.purchases)
        for row in rows
    ] == [
        (10, "electronics.smartphone", "electronics", "unknown", 2),
        (20, "unknown", "unknown", "samsung", 1),
        (21, "unknown", "unknown", "samsung", 1),
    ]


def test_daily_sales_of_a_price_zero_purchase_counts_it(make_purchases):
    # A free product is still a purchase: counted, with no revenue
    [row] = daily_sales(make_purchases({"price": Decimal("0.00")})).collect()

    assert (row.purchases, row.revenue) == (1, Decimal("0.00"))


def test_daily_sales_of_no_purchases_is_empty(spark):
    assert daily_sales(spark.createDataFrame([], PURCHASES_DDL)).count() == 0
