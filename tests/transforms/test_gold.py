"""Gold tables from silver purchases (and from gold): their grain, measures and labels."""

from datetime import date, datetime
from decimal import Decimal

import pytest
from chispa import assert_df_equality

from sales_pipeline.transforms.gold import (
    daily_sales,
    monthly_category_growth,
    top_customers,
    top_products,
)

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


# A gold daily sales row: 1 purchase of 100.00 in electronics.smartphone (category 10)
DEFAULT_DAILY = {
    "sale_date": DAY,
    "category_id": 10,
    "category_code": "electronics.smartphone",
    "category_l1": "electronics",
    "brand": "samsung",
    "purchases": 1,
    "revenue": Decimal("100.00"),
}
DAILY_SALES_COLUMNS = [field.split()[0] for field in DAILY_SALES_DDL.split(", ")]
GROWTH_DDL = (
    "month date, category_id bigint, category_code string, category_l1 string, "
    "purchases bigint, revenue decimal(30,2), previous_revenue decimal(30,2), "
    "revenue_growth_pct double"
)


@pytest.fixture
def make_daily(spark):
    """Gold daily sales from partial dicts over DEFAULT_DAILY."""

    def make(*overrides):

        rows = [
            tuple((DEFAULT_DAILY | override)[name] for name in DAILY_SALES_COLUMNS)
            for override in overrides
        ]
        return spark.createDataFrame(rows, DAILY_SALES_DDL)

    return make


def growth_of(table):
    """(month, category_id, revenue, previous_revenue, revenue_growth_pct) by category, month."""

    return [
        (row.month, row.category_id, row.revenue, row.previous_revenue, row.revenue_growth_pct)
        for row in table.orderBy("category_id", "month").collect()
    ]


def test_monthly_growth_sums_each_month_and_compares_with_the_one_before(spark, make_daily):

    daily = make_daily(
        {"sale_date": date(2026, 10, 1)},
        {"sale_date": date(2026, 10, 31), "brand": "apple", "revenue": Decimal("100.50")},
        {"sale_date": date(2026, 11, 15), "purchases": 3, "revenue": Decimal("301.00")},
    )

    oct_, nov = date(2026, 10, 1), date(2026, 11, 1)
    phone = ("electronics.smartphone", "electronics")
    assert_df_equality(
        monthly_category_growth(daily),
        spark.createDataFrame(
            [
                (oct_, 10, *phone, 2, Decimal("200.50"), None, None),
                (nov, 10, *phone, 3, Decimal("301.00"), Decimal("200.50"), 50.12),
            ],
            GROWTH_DDL,
        ),
        ignore_nullable=True,
        ignore_row_order=True,
    )


def test_monthly_growth_over_a_month_without_sales_is_null(make_daily):

    # No sale in November: December is not compared with October (the retired version did)
    daily = make_daily(
        {"sale_date": date(2026, 10, 5)},
        {"sale_date": date(2026, 12, 5), "revenue": Decimal("50.00")},
        {"sale_date": date(2027, 1, 5), "revenue": Decimal("75.00")},  # across the year
    )

    assert growth_of(monthly_category_growth(daily)) == [
        (date(2026, 10, 1), 10, Decimal("100.00"), None, None),
        (date(2026, 12, 1), 10, Decimal("50.00"), None, None),
        (date(2027, 1, 1), 10, Decimal("75.00"), Decimal("50.00"), 50.0),
    ]


def test_monthly_growth_compares_each_category_with_itself(make_daily):

    daily = make_daily(
        {"sale_date": date(2026, 10, 5)},
        {"sale_date": date(2026, 11, 5), "category_id": 11, "category_code": "computers.notebook"},
        # A code-less category, under the same label as another: apart all the same
        {"sale_date": date(2026, 10, 5), "category_id": 20, "category_code": "unknown"},
        {"sale_date": date(2026, 11, 5), "category_id": 21, "category_code": "unknown"},
    )

    assert [row[3] for row in growth_of(monthly_category_growth(daily))] == [None] * 4


def test_monthly_growth_from_a_month_of_free_products_is_null(make_daily):

    daily = make_daily(
        {"sale_date": date(2026, 10, 5), "revenue": Decimal("0.00")},
        {"sale_date": date(2026, 11, 5)},
        {"sale_date": date(2026, 12, 5), "revenue": Decimal("0.00")},
    )

    assert growth_of(monthly_category_growth(daily)) == [
        (date(2026, 10, 1), 10, Decimal("0.00"), None, None),
        (date(2026, 11, 1), 10, Decimal("100.00"), Decimal("0.00"), None),  # not infinite
        (date(2026, 12, 1), 10, Decimal("0.00"), Decimal("100.00"), -100.0),
    ]


TOP_PRODUCTS_DDL = (
    "month date, product_id bigint, category_code string, category_l1 string, brand string, "
    "purchases bigint, revenue decimal(20,2), rank int"
)
TOP_CUSTOMERS_DDL = (
    "month date, user_hash string, purchases bigint, revenue decimal(20,2), products bigint, "
    "rank int"
)
DEC = date(2026, 12, 1)


def test_top_products_ranks_each_month_within_each_department(spark, make_purchases):

    phone = {"product_id": 1, "price": Decimal("300.00")}
    tv = {"product_id": 2, "category_code": "electronics.video.tv", "price": Decimal("500.00")}
    sofa = {"product_id": 3, "category_code": "furniture.sofa", "category_l1": "furniture"}
    purchases = make_purchases(
        phone,
        phone | {"event_date": date(2026, 12, 31)},  # same month: summed
        tv,
        sofa,
        tv | {"event_date": date(2027, 1, 2), "event_time": datetime(2027, 1, 2)},
    )

    phone_labels = ("electronics.smartphone", "electronics", "samsung")
    tv_labels = ("electronics.video.tv", "electronics", "samsung")
    assert_df_equality(
        top_products(purchases=purchases, top=2),
        spark.createDataFrame(
            [
                (DEC, 1, *phone_labels, 2, Decimal("600.00"), 1),
                (DEC, 2, *tv_labels, 1, Decimal("500.00"), 2),
                (DEC, 3, "furniture.sofa", "furniture", "samsung", 1, Decimal("130.76"), 1),
                (date(2027, 1, 1), 2, *tv_labels, 1, Decimal("500.00"), 1),
            ],
            TOP_PRODUCTS_DDL,
        ),
        ignore_nullable=True,
        ignore_row_order=True,
    )


def test_top_products_keeps_only_the_top(make_purchases):

    purchases = make_purchases(*[{"product_id": n, "price": Decimal(n)} for n in range(1, 6)])

    rows = top_products(purchases=purchases, top=3).orderBy("rank").collect()

    assert [(row.product_id, row.rank) for row in rows] == [(5, 1), (4, 2), (3, 3)]


@pytest.mark.parametrize(
    "prices, expected",
    [
        # Tied at the last place: both kept, though that makes 3 for a top 2
        pytest.param(["9", "5", "5", "1"], [(1, 1), (2, 2), (3, 2)], id="tie at the cut"),
        # Tied at the first place: the next one is third, out of a top 2
        pytest.param(["9", "9", "5"], [(1, 1), (2, 1)], id="tie above the cut"),
    ],
)
def test_top_products_ties_share_a_place(make_purchases, prices, expected):

    purchases = make_purchases(
        *[{"product_id": n, "price": Decimal(price)} for n, price in enumerate(prices, start=1)]
    )

    rows = top_products(purchases=purchases, top=2).orderBy("rank", "product_id").collect()

    assert [(row.product_id, row.rank) for row in rows] == expected


def test_top_products_labels_a_product_as_of_its_last_purchase(make_purchases):

    # Reclassified during the month: ranked once, in the department of its last purchase
    purchases = make_purchases(
        {"event_time": datetime(2026, 12, 1), "category_l1": "appliances", "brand": None},
        {"event_time": datetime(2026, 12, 20), "category_code": None, "category_l1": None},
    )

    [row] = top_products(purchases).collect()

    labels = (row.category_code, row.category_l1, row.brand)
    assert (labels, row.purchases) == (("unknown", "unknown", "samsung"), 2)


def test_top_customers_ranks_each_month(spark, make_purchases):

    a, b = "a1" * 32, "c3" * 32
    purchases = make_purchases(
        {"user_hash": a, "product_id": 1},
        {"user_hash": a, "product_id": 1},  # the same product again: one product
        {"user_hash": a, "product_id": 2, "price": Decimal("10.00")},
        {"user_hash": b, "price": Decimal("400.00")},
        {"user_hash": b, "event_date": date(2027, 1, 2)},
    )

    assert_df_equality(
        top_customers(purchases=purchases, top=2),
        spark.createDataFrame(
            [
                (DEC, b, 1, Decimal("400.00"), 1, 1),
                (DEC, a, 3, Decimal("271.52"), 2, 2),
                (date(2027, 1, 1), b, 1, Decimal("130.76"), 1, 1),
            ],
            TOP_CUSTOMERS_DDL,
        ),
        ignore_nullable=True,
        ignore_row_order=True,
    )


def test_top_customers_keeps_only_the_top_with_ties(make_purchases):

    prices = ["3", "2", "2", "1"]
    purchases = make_purchases(
        *[{"user_hash": f"{n}" * 64, "price": Decimal(price)} for n, price in enumerate(prices)]
    )

    rows = top_customers(purchases=purchases, top=2).orderBy("rank", "user_hash").collect()

    assert [(row.user_hash[0], row.rank) for row in rows] == [("0", 1), ("1", 2), ("2", 2)]
