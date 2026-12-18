"""Gold: the silver purchases summed up for analysis, one function per gold table.

Gold tables answer business questions directly, so their labels are for people: a brand or
a category the data doesn't know is `"unknown"` here (silver keeps the null, which means
the same but reads as a gap). Each function returns a table, not a report: unsorted (a
written table has no row order; whoever reads it sorts).
"""

from pyspark.sql import Column, DataFrame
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
