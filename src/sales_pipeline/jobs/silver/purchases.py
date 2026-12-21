"""Build the silver purchases table from the silver events, recent days at a time.

    uv run python -m sales_pipeline.jobs.silver.purchases [--days N] [--input URI] [--output URI]

Reads s3a://silver/events/, keeps the purchases, each with its visit and what led to it
(transforms/purchases.py), and writes s3a://silver/purchases/, partitioned by `event_date`:
the day of the purchase (UTC). Then checks that `event_id` is unique in the days written
(quality/checks.py): a duplicate fails the job.

Idempotent like the events: each run rebuilds the purchases of the last N days (today
included) and leaves the older ones alone. It reads one event day more than it writes, so a
purchase just after midnight sees its whole visit (visits last hours at most: 7.5 in
October). Run it after the silver.events job: it reads what that job wrote.
"""

import argparse
import logging
import time
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from sales_pipeline import lake
from sales_pipeline.config import load_settings
from sales_pipeline.jobs import window
from sales_pipeline.logging_setup import configure_logging
from sales_pipeline.quality.checks import check_unique
from sales_pipeline.spark import build_spark
from sales_pipeline.transforms.purchases import to_purchases

# Explicit name: a job runs as "__main__" (see CLAUDE.md, logging conventions)
logger = logging.getLogger("sales_pipeline.jobs.silver.purchases")

KEY = ["event_id"]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--days",
        type=int,
        default=2,
        help="days of purchases to (re)build, today included (default: 2, today and yesterday)",
    )
    parser.add_argument("--input", help="silver events table (default: s3a://silver/events)")
    parser.add_argument("--output", help="silver purchases table (default: s3a://silver/purchases)")
    return parser.parse_args(argv)


def purchases_since(spark: SparkSession, source: str, first_day: date) -> DataFrame | None:
    """The purchases made on `first_day` or later, from the silver events in `source`; None
    if there are no events yet (no table, or one without data files, whose schema plain Parquet
    can't tell).

    Reads the events from the day before `first_day` on (a filter on the partition column:
    older days are never opened), so a purchase sees the start of a visit begun that day.
    """

    events = lake.read_table(spark=spark, uri=source)
    if events is None:
        return None
    recent = events.filter(F.col("event_date") >= F.lit(first_day - timedelta(days=1)))
    return to_purchases(recent).filter(F.col("event_date") >= F.lit(first_day))


def log_summary(written: DataFrame) -> None:
    """One line per day written: purchases, revenue, and how many were carted first."""

    summary = written.groupBy("event_date").agg(
        F.count("*").alias("purchases"),
        F.sum("price").alias("revenue"),
        F.count_if("carted_before").alias("carted_before"),
    )
    for row in summary.orderBy("event_date").collect():  # one row per day
        logger.info("%s: %s purchases, %s in revenue, %s carted before", *row)


def main(argv: list[str] | None = None) -> None:

    args = parse_args(argv)
    configure_logging()
    settings = load_settings()
    source = args.input or settings.silver_events_uri
    target = args.output or settings.silver_purchases_uri
    first_day = window.first_day(args.days)

    with build_spark(app_name="silver-purchases", settings=settings) as spark:
        start = time.time()
        purchases = purchases_since(spark=spark, source=source, first_day=first_day)
        if purchases is None:
            logger.info("Nothing in %s yet", source)
            return
        # Replaces the days built, one file per day
        lake.overwrite_partitions(df=purchases, uri=target, column="event_date")
        logger.info("Wrote %s, purchases since %s (%.1fs)", target, first_day, time.time() - start)

        written = lake.read_back(
            spark=spark, uri=target, schema=purchases.schema, column="event_date", first=first_day
        )
        log_summary(written)
        # The key, unique in what was written: else the table is wrong, and the job fails
        check_unique(table=written, key=KEY, name=target)


if __name__ == "__main__":
    main()
