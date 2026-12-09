"""Business analyses over the flat sales orders (SALES_SCHEMA).

Every function is pure: it takes the sales DataFrame and returns a new, lazy DataFrame.
No reading, writing or show(): the caller decides where the data comes from and what to
do with the result. That makes each analysis testable with a few hand-built rows.

Each analysis filters what it needs (e.g. only completed orders) itself, so callers
can't forget to, and the results are sorted for presentation.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def completed_orders(sales: DataFrame) -> DataFrame:
    """Orders that count as revenue (cancelled and returned ones don't)."""
    return sales.filter(F.col("status") == "completed")


def revenue_by_city(sales: DataFrame) -> DataFrame:
    """Orders, revenue, average ticket and customers per city (shuffle on groupBy)."""
    return (
        completed_orders(sales)
        .groupBy("country", "city")
        .agg(
            F.count("*").alias("orders"),
            F.sum("total_amount").cast("decimal(18,2)").alias("revenue"),
            F.round(F.avg("total_amount"), 2).alias("avg_ticket"),
            # Approximate distinct is much cheaper than an exact countDistinct on big data
            F.approx_count_distinct("customer_id").alias("customers"),
        )
        .orderBy(F.desc("revenue"))
    )


def top_products_by_country(sales: DataFrame, top_n: int = 3) -> DataFrame:
    """Top products by revenue in each country (window function partitioned by country)."""
    product_rank = Window.partitionBy("country").orderBy(F.desc("revenue"))
    return (
        completed_orders(sales)
        .groupBy("country", "product")
        .agg(F.sum("total_amount").cast("decimal(18,2)").alias("revenue"))
        .withColumn("rank", F.row_number().over(product_rank))
        .filter(F.col("rank") <= top_n)
        .orderBy("country", "rank")
    )


def monthly_revenue_by_category(sales: DataFrame) -> DataFrame:
    """Monthly revenue per category with month-over-month growth (lag over a window)."""
    month_order = Window.partitionBy("category").orderBy("month")
    return (
        completed_orders(sales)
        .withColumn("month", F.date_trunc("month", "order_ts").cast("date"))
        .groupBy("category", "month")
        .agg(F.sum("total_amount").cast("decimal(18,2)").alias("revenue"))
        .withColumn("prev_revenue", F.lag("revenue").over(month_order))
        .withColumn(
            "mom_growth_pct",
            F.round((F.col("revenue") / F.col("prev_revenue") - 1) * 100, 2),
        )
        .drop("prev_revenue")
        .orderBy("category", "month")
    )


def channel_status_rates(sales: DataFrame) -> DataFrame:
    """Cancellation, return, discount and missing-payment rates per channel.

    Conditional aggregation over ALL orders: the average of a 0/1 flag is a rate.
    """
    return (
        sales.groupBy("channel")
        .agg(
            F.count("*").alias("orders"),
            F.round(F.avg((F.col("status") == "cancelled").cast("int")) * 100, 2).alias(
                "cancel_rate_pct"
            ),
            F.round(F.avg((F.col("status") == "returned").cast("int")) * 100, 2).alias(
                "return_rate_pct"
            ),
            F.round(F.avg("discount_pct") * 100, 2).alias("avg_discount_pct"),
            F.round(F.avg(F.col("payment_method").isNull().cast("int")) * 100, 2).alias(
                "missing_payment_pct"
            ),
        )
        .orderBy(F.desc("orders"))
    )


def top_customers(sales: DataFrame) -> DataFrame:
    """Customers ranked by revenue, anonymous orders excluded.

    The skew in customer_id shows up here: a few customers concentrate most orders.
    """
    return (
        completed_orders(sales)
        .filter(F.col("customer_id").isNotNull())
        .groupBy("customer_id")
        .agg(
            F.count("*").alias("orders"),
            F.sum("total_amount").cast("decimal(18,2)").alias("revenue"),
            F.countDistinct("product").alias("distinct_products"),
        )
        .orderBy(F.desc("revenue"))
    )
