"""Build the gold monthly category growth table from the gold daily sales, whole each run.

    uv run python -m sales_pipeline.jobs.gold.monthly_category_growth [--input URI] [--output URI]

Reads s3a://gold/daily_sales/, sums it up per month and category with the growth over the
previous calendar month (transforms/gold.py) and writes s3a://gold/monthly_category_growth/,
one file, not partitioned. Then checks that each month and category is in one row: a
duplicate fails the job.

Rebuilt whole on each run, not a window of recent days: a month's growth depends on the
month before, and the table is small (a row per month and category: a few thousand a
month), so reading every day of daily sales costs less than keeping track of what changed.
Idempotent. Run it after the gold.daily_sales job: it reads what that job wrote.
"""

import argparse
import logging
import time

from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from sales_pipeline import lake
from sales_pipeline.config import load_settings
from sales_pipeline.logging_setup import configure_logging
from sales_pipeline.quality.checks import check_unique
from sales_pipeline.spark import build_spark
from sales_pipeline.transforms.gold import monthly_category_growth

# Explicit name: a job runs as "__main__" (see CLAUDE.md, logging conventions)
logger = logging.getLogger("sales_pipeline.jobs.gold.monthly_category_growth")

KEY = ["month", "category_id", "category_code", "category_l1"]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--input", help="gold daily sales table (default: s3a://gold/daily_sales)")
    parser.add_argument(
        "--output",
        help="gold monthly category growth table (default: s3a://gold/monthly_category_growth)",
    )
    return parser.parse_args(argv)


def read_daily_sales(spark: SparkSession, source: str) -> DataFrame | None:
    """Every day of the gold daily sales in `source`; None if there are no sales yet (no
    table, or one without data files, whose schema plain Parquet can't tell)."""
    try:
        return spark.read.parquet(source)
    except AnalysisException as error:
        if error.getCondition() not in ("PATH_NOT_FOUND", "UNABLE_TO_INFER_SCHEMA"):
            raise
        return None


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    configure_logging()
    settings = load_settings()
    source = args.input or settings.gold_daily_sales_uri
    target = args.output or settings.gold_monthly_category_growth_uri

    spark = build_spark("gold-monthly-category-growth", settings)
    try:
        start = time.time()
        daily = read_daily_sales(spark, source)
        if daily is None:
            logger.info("No sales in %s yet", source)
            return
        growth = monthly_category_growth(daily)
        lake.overwrite(growth, target)
        logger.info("Wrote %s (%.1fs)", target, time.time() - start)

        # What the run wrote, read back (with the schema: no sales gives a table without
        # data files)
        written = spark.read.schema(growth.schema).parquet(target)
        summary = written.groupBy("month").agg(
            F.count("*").alias("categories"),
            F.sum("revenue").alias("revenue"),
            F.count("revenue_growth_pct").alias("with_growth"),
        )
        for row in summary.orderBy("month").collect():  # one row per month
            logger.info(
                "%s: %s categories, %s in revenue, %s with a growth over the month before",
                row["month"],
                row["categories"],
                row["revenue"],
                row["with_growth"],
            )
        # One row per month and category: else the table is wrong, and the job fails
        check_unique(written, KEY, target)
        logger.info("Checked: one row per month and category")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
