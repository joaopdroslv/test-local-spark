"""Build the gold daily sales table from the silver purchases, recent days at a time.

    uv run python -m sales_pipeline.jobs.gold.daily_sales [--days N] [--input URI] [--output URI]

Reads s3a://silver/purchases/, sums them up per day, category and brand
(transforms/gold.py) and writes s3a://gold/daily_sales/, partitioned by `sale_date` (UTC).
Then checks that each day, category and brand is in one row of the days written
(quality/checks.py): a duplicate fails the job.

Idempotent like silver: each run rebuilds the last N days (today included) and leaves the
older ones alone; a day's sums only need that day's purchases. Run it after the
silver.purchases job: it reads what that job wrote.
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
from sales_pipeline.transforms.gold import daily_sales

# Explicit name: a job runs as "__main__" (see CLAUDE.md, logging conventions)
logger = logging.getLogger("sales_pipeline.jobs.gold.daily_sales")

KEY = ["sale_date", "category_id", "category_code", "category_l1", "brand"]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--days",
        type=int,
        default=2,
        help="days of sales to (re)build, today included (default: 2, today and yesterday)",
    )
    parser.add_argument("--input", help="silver purchases table (default: s3a://silver/purchases)")
    parser.add_argument("--output", help="gold daily sales table (default: s3a://gold/daily_sales)")
    return parser.parse_args(argv)


def sales_since(spark: SparkSession, source: str, first_day: date) -> DataFrame | None:
    """The daily sales from `first_day` on, from the silver purchases in `source`; None if
    there are no purchases yet.

    Reads only the purchase days from `first_day` on (a filter on the partition column:
    older days are never opened). "No purchases yet" is either no table (PATH_NOT_FOUND) or
    one the purchases job wrote before the first purchase, without data files, whose schema
    plain Parquet can't tell (UNABLE_TO_INFER_SCHEMA).
    """
    try:
        purchases = spark.read.parquet(source)
    except AnalysisException as error:
        if error.getCondition() not in ("PATH_NOT_FOUND", "UNABLE_TO_INFER_SCHEMA"):
            raise
        return None
    return daily_sales(purchases.filter(F.col("event_date") >= F.lit(first_day)))


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    configure_logging()
    settings = load_settings()
    source = args.input or settings.silver_purchases_uri
    target = args.output or settings.gold_daily_sales_uri
    first_day = datetime.now(UTC).date() - timedelta(days=args.days - 1)

    spark = build_spark("gold-daily-sales", settings)
    try:
        start = time.time()
        sales = sales_since(spark, source, first_day)
        if sales is None:
            logger.info("No purchases in %s yet", source)
            return
        # Replaces the days built, one file per day
        lake.overwrite_partitions(sales, target, "sale_date")
        logger.info("Wrote %s, sales since %s (%.1fs)", target, first_day, time.time() - start)

        # What the run wrote, read back (with the schema: a run before the window's first
        # purchase leaves a table without data files)
        written = (
            spark.read.schema(sales.schema)
            .parquet(target)
            .filter(F.col("sale_date") >= F.lit(first_day))
        )
        summary = written.groupBy("sale_date").agg(
            F.count("*").alias("rows"),
            F.sum("purchases").alias("purchases"),
            F.sum("revenue").alias("revenue"),
        )
        for row in summary.orderBy("sale_date").collect():  # one row per day
            logger.info(
                "%s: %s rows (category x brand), %s purchases, %s in revenue",
                row["sale_date"],
                row["rows"],
                row["purchases"],
                row["revenue"],
            )
        # One row per day, category and brand: else the table is wrong, and the job fails
        check_unique(written, KEY, target)
        logger.info("Checked: one row per day, category and brand in the days written")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
