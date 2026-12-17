"""Build the silver events table from bronze, recent event days at a time.

    uv run python -m sales_pipeline.jobs.silver.events [--days N] [--input URI] [--output URI]

Reads s3a://bronze/events/, keeps the rows that pass the data quality checks (logging how
many each rule left out), each event once, with the category of the latest ERP snapshot in
s3a://bronze/erp/ and the user hashed (transforms/silver.py), and writes s3a://silver/events/,
partitioned by `event_date`: the day the event happened (UTC), not the day it arrived like
bronze, because that is how the analyses query it. Then checks that `event_id` is unique in
the days written (quality/checks.py): a duplicate fails the job.

Idempotent like bronze: each run rebuilds the event days it covers (the last N, today
included) and leaves the older ones alone. A rebuilt day is complete: an event is sent after
it happens (`sent_at >= event_time`), so all the events of those days are in bronze's
arrival days from the first one on, and only those arrival days are read. And only those
event days are written: an event of an older day that arrived after midnight is left out,
instead of replacing its day with a part of it. An event arriving after its day has left
the window stays only in bronze (late data, TODO 8.4).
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
from sales_pipeline.quality.checks import check_unique, failure_counts, with_failures
from sales_pipeline.spark import build_spark
from sales_pipeline.transforms.silver import enrich_events, to_silver_events

# Explicit name: a job runs as "__main__" (see CLAUDE.md, logging conventions)
logger = logging.getLogger("sales_pipeline.jobs.silver.events")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--days",
        type=int,
        default=2,
        help="event days to (re)build, today included (default: 2, today and yesterday)",
    )
    parser.add_argument("--input", help="bronze events table (default: s3a://bronze/events)")
    parser.add_argument("--output", help="silver events table (default: s3a://silver/events)")
    return parser.parse_args(argv)


def read_bronze(spark: SparkSession, source: str, first_day: date) -> DataFrame | None:
    """The bronze rows of the events that happened on `first_day` or later; None if bronze
    is empty.

    Two filters: on `_landing_date` (bronze's partition: older arrival days are never
    opened) and on `event_time` (the events of older days that arrived late). A row without
    an `event_time` (an unreadable line, or the field missing) is read too: it has no day,
    and the quality checks must see it to count it (and the quarantine, TODO 6.5, to keep it).
    """
    try:
        bronze = spark.read.parquet(source)
    except AnalysisException as error:
        if error.getCondition() != "PATH_NOT_FOUND":
            raise
        return None
    # Midnight UTC as an aware datetime: the same instant whatever the session time zone
    first_instant = datetime(first_day.year, first_day.month, first_day.day, tzinfo=UTC)
    recent = F.col("event_time") >= F.lit(first_instant)
    return bronze.filter(
        (F.col("_landing_date") >= F.lit(first_day)) & (recent | F.col("event_time").isNull())
    )


def read_latest_snapshot(spark: SparkSession, source: str) -> DataFrame:
    """The latest daily snapshot of an ERP table in bronze (`source`: bronze/erp/<table>).

    Master data changes slowly: today's categories apply to every event day rebuilt. Fails
    when there is no snapshot yet (the bronze.erp job hasn't run): silver needs the master data.
    """
    try:
        snapshots = spark.read.parquet(source)
    except AnalysisException as error:
        if error.getCondition() != "PATH_NOT_FOUND":
            raise
        raise FileNotFoundError(
            f"No ERP snapshot in {source}: run the bronze.erp job first"
        ) from None
    latest = snapshots.agg(F.max("_snapshot_date")).first()[0]
    logger.info("Master data: %s, snapshot of %s", source, latest)
    # A filter on the partition column: only that day's folder is read
    return snapshots.filter(F.col("_snapshot_date") == F.lit(latest))


def log_failures(bronze: DataFrame) -> None:
    """How many of the bronze rows read break each data quality rule: silver leaves them out."""
    failures = failure_counts(with_failures(bronze)).collect()  # one row per rule broken
    if not failures:
        logger.info("Every bronze row read passes the data quality checks")
    for row in failures:
        logger.warning("%s bronze rows left out: %s", row["rows"], row["rule"])


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    configure_logging()
    settings = load_settings()
    source = args.input or settings.bronze_events_uri
    target = args.output or settings.silver_events_uri
    first_day = datetime.now(UTC).date() - timedelta(days=args.days - 1)

    spark = build_spark("silver-events", settings)
    try:
        start = time.time()
        bronze = read_bronze(spark, source, first_day)
        if bronze is None:
            logger.info("Nothing in %s yet", source)
            return
        log_failures(bronze)
        products = read_latest_snapshot(spark, f"{settings.bronze_erp_uri}/products")
        categories = read_latest_snapshot(spark, f"{settings.bronze_erp_uri}/categories")
        silver = enrich_events(
            to_silver_events(bronze), products, categories, settings.user_hash_salt
        )
        # Replaces the event days built, one file per day
        lake.overwrite_partitions(silver, target, "event_date")
        logger.info("Wrote %s, event days since %s (%.1fs)", target, first_day, time.time() - start)

        # What the run wrote, read back, next to the bronze rows it came from (both Parquet)
        written = spark.read.parquet(target).filter(F.col("event_date") >= F.lit(first_day))
        in_bronze = dict(
            bronze.groupBy(F.to_date("event_time").alias("day")).count().collect()
        )  # one row per day
        for row in written.groupBy("event_date").count().orderBy("event_date").collect():
            logger.info(
                "%s: %s events from %s bronze rows (duplicates and failed rows left out)",
                row["event_date"],
                row["count"],
                in_bronze.get(row["event_date"], 0),
            )
        # The key, unique in what was written: else the table is wrong, and the job fails
        check_unique(written, ["event_id"], target)
        logger.info("Checked: event_id unique in the days written")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
