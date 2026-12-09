"""Unit tests for sales_pipeline.transforms.sales_analytics.

Each test builds a handful of orders that state one case, runs one analysis and compares
the full result (schema, values and row order) with chispa. Nullability is ignored:
Spark infers it from the expressions, and it is not part of what these tests check.
"""

from datetime import date, datetime
from decimal import Decimal

from chispa import assert_df_equality

from sales_pipeline.transforms.sales_analytics import (
    channel_status_rates,
    completed_orders,
    monthly_revenue_by_category,
    revenue_by_city,
    top_customers,
    top_products_by_country,
)


def assert_equal(result, expected):
    assert_df_equality(result, expected, ignore_nullable=True)


# --- completed_orders ---------------------------------------------------------------------


def test_completed_orders_keeps_only_completed(make_sales):
    sales = make_sales(
        {"status": "completed"},
        {"status": "cancelled"},
        {"status": "returned"},
        {"status": "completed"},
    )

    result = completed_orders(sales)

    assert [row.order_id for row in result.collect()] == [1, 4]


# --- revenue_by_city -----------------------------------------------------------------------


def test_revenue_by_city_aggregates_completed_orders_per_city(make_sales, spark):
    sales = make_sales(
        {"city": "New York", "customer_id": 1, "total_amount": 100.0},
        {"city": "New York", "customer_id": 2, "total_amount": 300.0},
        {"city": "New York", "customer_id": 2, "total_amount": 200.0},
        # cancelled: not revenue, must not count anywhere
        {"city": "New York", "customer_id": 3, "total_amount": 1000.0, "status": "cancelled"},
        {
            "city": "London",
            "state": "England",
            "country": "United Kingdom",
            "customer_id": 4,
            "total_amount": 50.0,
        },
    )

    result = revenue_by_city(sales)

    expected = spark.createDataFrame(
        [
            ("United States", "New York", 3, Decimal("600.00"), 200.0, 2),
            ("United Kingdom", "London", 1, Decimal("50.00"), 50.0, 1),
        ],
        "country string, city string, orders bigint, revenue decimal(18,2), "
        "avg_ticket double, customers bigint",
    )
    assert_equal(result, expected)


def test_revenue_by_city_rounds_average_ticket(make_sales, spark):
    sales = make_sales({"total_amount": 10.0}, {"total_amount": 10.0}, {"total_amount": 10.01})

    result = revenue_by_city(sales).select("avg_ticket")

    expected = spark.createDataFrame([(10.0,)], "avg_ticket double")  # 10.0033... -> 10.0
    assert_equal(result, expected)


# --- top_products_by_country ---------------------------------------------------------------


def test_top_products_by_country_ranks_by_revenue_within_each_country(make_sales, spark):
    sales = make_sales(
        {"product": "laptop", "total_amount": 500.0},
        {"product": "mouse", "total_amount": 300.0},
        {"product": "desk", "total_amount": 150.0},
        {"product": "desk", "total_amount": 50.0},
        {"product": "keyboard", "total_amount": 100.0},  # 4th place: out of the top 3
        # a cancelled order must not push keyboard into the top 3
        {"product": "keyboard", "total_amount": 9999.0, "status": "cancelled"},
        {"country": "Canada", "city": "Toronto", "product": "tablet", "total_amount": 70.0},
    )

    result = top_products_by_country(sales)

    expected = spark.createDataFrame(
        [
            ("Canada", "tablet", Decimal("70.00"), 1),
            ("United States", "laptop", Decimal("500.00"), 1),
            ("United States", "mouse", Decimal("300.00"), 2),
            ("United States", "desk", Decimal("200.00"), 3),
        ],
        "country string, product string, revenue decimal(18,2), rank int",
    )
    assert_equal(result, expected)


def test_top_products_by_country_respects_top_n(make_sales):
    sales = make_sales(
        {"product": "laptop", "total_amount": 500.0},
        {"product": "mouse", "total_amount": 300.0},
    )

    result = top_products_by_country(sales, top_n=1)

    assert [(row.product, row.rank) for row in result.collect()] == [("laptop", 1)]


# --- monthly_revenue_by_category -----------------------------------------------------------


def test_monthly_revenue_by_category_with_month_over_month_growth(make_sales, spark):
    sales = make_sales(
        {"order_ts": datetime(2025, 1, 2, 8, 0), "total_amount": 100.0},
        # last second of January (UTC session time zone): still January
        {"order_ts": datetime(2025, 1, 31, 23, 59, 59), "total_amount": 100.0},
        {"order_ts": datetime(2025, 2, 10), "total_amount": 300.0},
        # no sales in March: April is compared with February, the previous month WITH sales
        {"order_ts": datetime(2025, 4, 5), "total_amount": 150.0},
        # first month of a category has no previous month: growth is null
        {"order_ts": datetime(2025, 2, 1), "category": "furniture", "total_amount": 80.0},
    )

    result = monthly_revenue_by_category(sales)

    expected = spark.createDataFrame(
        [
            ("electronics", date(2025, 1, 1), Decimal("200.00"), None),
            ("electronics", date(2025, 2, 1), Decimal("300.00"), Decimal("50.00")),
            ("electronics", date(2025, 4, 1), Decimal("150.00"), Decimal("-50.00")),
            ("furniture", date(2025, 2, 1), Decimal("80.00"), None),
        ],
        "category string, month date, revenue decimal(18,2), mom_growth_pct decimal(26,2)",
    )
    assert_equal(result, expected)


# --- channel_status_rates ------------------------------------------------------------------


def test_channel_status_rates_over_all_orders(make_sales, spark):
    sales = make_sales(
        # online: 4 orders -> 1 cancelled (25%), 1 returned (25%), 1 without payment (25%),
        # discounts 0 / 10% / 0 / 10% -> average 5%
        {"channel": "online", "status": "completed", "discount_pct": 0.0},
        {"channel": "online", "status": "cancelled", "discount_pct": 0.10},
        {"channel": "online", "status": "returned", "discount_pct": 0.0},
        {"channel": "online", "payment_method": None, "discount_pct": 0.10},
        {"channel": "store"},
    )

    result = channel_status_rates(sales)

    expected = spark.createDataFrame(
        [
            ("online", 4, 25.0, 25.0, 5.0, 25.0),
            ("store", 1, 0.0, 0.0, 0.0, 0.0),
        ],
        "channel string, orders bigint, cancel_rate_pct double, return_rate_pct double, "
        "avg_discount_pct double, missing_payment_pct double",
    )
    assert_equal(result, expected)


# --- top_customers -------------------------------------------------------------------------


def test_top_customers_ranks_identified_customers_by_completed_revenue(make_sales, spark):
    sales = make_sales(
        {"customer_id": 1, "product": "laptop", "total_amount": 100.0},
        {"customer_id": 1, "product": "laptop", "total_amount": 100.0},
        {"customer_id": 1, "product": "mouse", "total_amount": 50.0},
        {"customer_id": 2, "product": "desk", "total_amount": 400.0},
        # not completed: ignored
        {"customer_id": 2, "product": "desk", "total_amount": 1000.0, "status": "returned"},
        # anonymous walk-in purchase: excluded
        {"customer_id": None, "channel": "store", "total_amount": 5000.0},
    )

    result = top_customers(sales)

    expected = spark.createDataFrame(
        [
            (2, 1, Decimal("400.00"), 1),
            (1, 3, Decimal("250.00"), 2),
        ],
        "customer_id bigint, orders bigint, revenue decimal(18,2), distinct_products bigint",
    )
    assert_equal(result, expected)
