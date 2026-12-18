"""Build the gold top products table from the silver purchases, the recent months at a time.

    uv run python -m sales_pipeline.jobs.gold.top_products [--days N] [--top N] [--input URI]
        [--output URI]

Reads s3a://silver/purchases/, ranks each month's products by revenue within their
department (transforms/gold.py) and writes s3a://gold/top_products/, partitioned by `month`
(its first day). Then checks that each product is in one row per month: a duplicate fails
the job.

A ranking doesn't add up from days (a month's top is not made of each day's tops), so each
run rebuilds whole months: every month the last N days touch, from all its purchases (the
month to date for the current one). Idempotent. Run it after the silver.purchases job: it
reads what that job wrote.
"""

import argparse
import logging
import time
from datetime import UTC, date, datetime, timedelta

from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from sales_pipeline import lake
from sales_pipeline.config import load_settings
from sales_pipeline.logging_setup import configure_logging
from sales_pipeline.quality.checks import check_unique
from sales_pipeline.spark import build_spark
from sales_pipeline.transforms.gold import top_products

# Explicit name: a job runs as "__main__" (see CLAUDE.md, logging conventions)
logger = logging.getLogger("sales_pipeline.jobs.gold.top_products")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--days",
        type=int,
        default=2,
        help="rebuild every month these last days touch, today included (default: 2)",
    )
    parser.add_argument(
        "--top", type=int, default=10, help="products per department and month (default: 10)"
    )
    parser.add_argument("--input", help="silver purchases table (default: s3a://silver/purchases)")
    parser.add_argument(
        "--output", help="gold top products table (default: s3a://gold/top_products)"
    )
    return parser.parse_args(argv)


def purchases_of_months(spark: SparkSession, source: str, first_day: date) -> DataFrame | None:
    """Every purchase of the months from `first_day`'s on, from the silver purchases in
    `source`; None if there are no purchases yet (no table, or one without data files).

    From the first day of `first_day`'s month: a month is ranked from all its purchases. A
    filter on the partition column, so older days are never opened.
    """
    try:
        purchases = spark.read.parquet(source)
    except AnalysisException as error:
        if error.getCondition() not in ("PATH_NOT_FOUND", "UNABLE_TO_INFER_SCHEMA"):
            raise
        return None
    return purchases.filter(F.col("event_date") >= F.lit(first_day.replace(day=1)))


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    configure_logging()
    settings = load_settings()
    source = args.input or settings.silver_purchases_uri
    target = args.output or settings.gold_top_products_uri
    first_month = (datetime.now(UTC).date() - timedelta(days=args.days - 1)).replace(day=1)

    spark = build_spark("gold-top-products", settings)
    try:
        start = time.time()
        purchases = purchases_of_months(spark, source, first_month)
        if purchases is None:
            logger.info("No purchases in %s yet", source)
            return
        top = top_products(purchases, args.top)
        # Replaces the months built, one file per month
        lake.overwrite_partitions(top, target, "month")
        logger.info("Wrote %s, months since %s (%.1fs)", target, first_month, time.time() - start)

        # What the run wrote, read back (with the schema: a run before the first purchase
        # of the month leaves a table without data files)
        written = (
            spark.read.schema(top.schema)
            .parquet(target)
            .filter(F.col("month") >= F.lit(first_month))
        )
        summary = written.groupBy("month").agg(
            F.count("*").alias("rows"),
            F.count_distinct("category_l1").alias("departments"),
            F.sum("revenue").alias("revenue"),
        )
        for row in summary.orderBy("month").collect():  # one row per month
            logger.info(
                "%s: %s products in the top of %s departments, %s in revenue",
                row["month"],
                row["rows"],
                row["departments"],
                row["revenue"],
            )
        # One row per product and month: else the table is wrong, and the job fails
        check_unique(written, ["month", "product_id"], target)
        logger.info("Checked: one row per product and month")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
