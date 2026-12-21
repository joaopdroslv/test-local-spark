"""Gold: the silver purchases summed up for analysis (directly, or through another gold table),
one function per gold table.

Gold tables answer business questions directly, so their labels are for people: a brand or
a category the data doesn't know is `"unknown"` here (silver keeps the null, which means
the same but reads as a gap). Each function returns a table, not a report: unsorted (a
written table has no row order; whoever reads it sorts).
"""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

UNKNOWN = "unknown"


def label(column: str) -> Column:
    """`column`, with `"unknown"` for a null."""

    return F.coalesce(F.col(column), F.lit(UNKNOWN)).alias(column)


def daily_sales(purchases: DataFrame) -> DataFrame:
    """Purchases and revenue per day, category and brand, from the silver `purchases`.

    One row per `sale_date` (the purchase's `event_date`, UTC) x category x brand. The
    category is its `category_id` (a category without a code is still apart from the
    others) with its `category_code` and department (`category_l1`), labels to group by.

    Only additive measures: summed over days, brands or categories they stay right, so
    this one table answers "revenue by category per month" or "by brand per day". A count
    of distinct buyers or an average ticket would not (a buyer of two days counted twice):
    they are computed when queried, from the rows they are about.
    """

    return purchases.groupBy(
        F.col("event_date").alias("sale_date"),
        "category_id",
        label("category_code"),
        label("category_l1"),
        label("brand"),
    ).agg(
        F.count("*").alias("purchases"),
        F.sum("price").alias("revenue"),
    )


def monthly_category_growth(daily: DataFrame) -> DataFrame:
    """Revenue per month and category, with its growth over the previous calendar month,
    from the gold `daily` sales.

    One row per `month` (its first day) x category (`category_id`, `category_code`,
    `category_l1`, as in daily sales). `previous_revenue` is the revenue of the month just
    before; `revenue_growth_pct` the change from it, in percent (rounded to 2 decimals). Both
    are null when the category sold nothing in the month before, and the growth too when that
    revenue was 0 (only free products): growth from nothing has no size. The latest month is
    the month to date: its growth compares part of a month with a whole one.
    """

    category = ["category_id", "category_code", "category_l1"]
    monthly = daily.groupBy(
        F.trunc("sale_date", "month").alias("month"),
        *category,
    ).agg(
        F.sum("purchases").alias("purchases"),
        F.sum("revenue").alias("revenue"),
    )
    # The category's month before this one (among the months it sold in): it is the
    # previous calendar month only if no month is missing in between
    in_order = Window.partitionBy(*category).orderBy("month")
    is_next = F.lag("month").over(in_order) == F.add_months("month", -1)
    previous = F.when(is_next, F.lag("revenue").over(in_order))
    return monthly.withColumn("previous_revenue", previous).withColumn(
        "revenue_growth_pct",
        # try_divide: in ANSI mode a division by zero raises; this gives null instead
        F.round(
            (F.try_divide(F.col("revenue"), F.col("previous_revenue")).cast("double") - 1) * 100,
            2,
        ),
    )


def ranked(totals: DataFrame, within: list[str], top: int) -> DataFrame:
    """The rows of `totals` among the `top` by revenue within each `within` group, + `rank`.

    `rank`, not `row_number`: rows with the same revenue share a place, and the next place
    skips (1, 2, 2, 4), so a tie at the last place keeps every tied row (a group can have
    more than `top` rows) instead of leaving one out by an arbitrary order. Not
    `dense_rank` (1, 2, 2, 3): it would let more than `top` rows above the cut.
    """

    order = Window.partitionBy(*within).orderBy(F.desc("revenue"))
    return totals.withColumn("rank", F.rank().over(order)).filter(F.col("rank") <= top)


def top_products(purchases: DataFrame, top: int = 10) -> DataFrame:
    """The `top` products of each month by revenue within their department, from the silver
    `purchases`.

    One row per `month` (its first day) x product among the top of its department
    (`category_l1`), with its purchases, revenue and `rank` (see `ranked`: ties share a
    place). A product's labels (`category_code`, `category_l1`, `brand`) are those of its
    last purchase in the month: a product is ranked once, in one department, even if a label
    changed during the month.
    """

    month = F.trunc("event_date", "month").alias("month")
    last = F.max(F.struct("event_time", "event_id", "category_code", "category_l1", "brand"))
    totals = (
        purchases.groupBy(month, "product_id")
        .agg(
            F.count("*").alias("purchases"),
            F.sum("price").alias("revenue"),
            last.alias("_last"),
        )
        .select(
            "month",
            "product_id",
            *[
                F.coalesce(F.col(f"_last.{name}"), F.lit(UNKNOWN)).alias(name)
                for name in ["category_code", "category_l1", "brand"]
            ],
            "purchases",
            "revenue",
        )
    )
    return ranked(totals=totals, within=["month", "category_l1"], top=top)


def top_customers(purchases: DataFrame, top: int = 100) -> DataFrame:
    """The `top` customers of each month by revenue, from the silver `purchases`.

    One row per `month` (its first day) x customer (`user_hash`) among the top, with their
    purchases, revenue, distinct products bought and `rank` (see `ranked`: ties share a
    place). The customer is the salted hash silver keeps: who it is stays out of gold too.
    """

    totals = purchases.groupBy(F.trunc("event_date", "month").alias("month"), "user_hash").agg(
        F.count("*").alias("purchases"),
        F.sum("price").alias("revenue"),
        F.count_distinct("product_id").alias("products"),
    )
    return ranked(totals=totals, within=["month"], top=top)
