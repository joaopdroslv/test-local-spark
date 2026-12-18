"""Build the silver events table from bronze, recent event days at a time.

    uv run python -m sales_pipeline.jobs.silver.events [--days N] [--input URI] [--output URI]
        [--quarantine URI]

Reads s3a://bronze/events/, keeps the rows that pass the data quality checks, each event
once, with the category of the latest ERP snapshot in s3a://bronze/erp/ and the user hashed
(transforms/silver.py), and writes s3a://silver/events/, partitioned by `event_date`: the day
the event happened (UTC), not the day it arrived like bronze, because that is how the
analyses query it. Then checks that `event_id` is unique in the days written
(quality/checks.py): a duplicate fails the job.

The rows that fail the checks go to s3a://quarantine/events/, whole (the raw line, where it
came from) and with the rules they break (`_failures`), partitioned by `_landing_date`, the
day they arrived: a broken row may have no event time. The job logs how many rows each rule
sent there. The quarantine is this job's second output, not a job of its own: the same check
splits the rows between the two tables. Its own bucket, because its rows are bronze rows,
with the `user_id` that silver hashes.

Idempotent like bronze: each run rebuilds the event days it covers (the last N, today
included) and leaves the older ones alone. A rebuilt day is complete: an event is sent after
it happens (`sent_at >= event_time`), so all the events of those days are in bronze's
arrival days from the first one on, and only those arrival days are read (all their rows:
the quarantine rebuilds those arrival days, so it needs every row of them). And only those
event days are written to silver: an event of an older day that arrived after midnight is left out,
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
from sales_pipeline.quality.checks import check_unique, failure_counts, to_quarantine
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
    parser.add_argument(
        "--quarantine",
        help="where the rows failing the checks go (default: s3a://quarantine/events)",
    )
    return parser.parse_args(argv)


def read_bronze(spark: SparkSession, source: str, first_day: date) -> DataFrame | None:
    """The bronze rows that arrived on `first_day` or later; None if bronze is empty (no
    table, or one without data files, whose schema plain Parquet can't tell).

    A filter on `_landing_date`, bronze's partition: older arrival days are never opened.
    All the rows of the days read, whatever their event time: the quarantine rebuilds those
    arrival days, so it must see each of their rows (silver then keeps its own days:
    `events_since`).
    """
    try:
        bronze = spark.read.parquet(source)
    except AnalysisException as error:
        if error.getCondition() not in ("PATH_NOT_FOUND", "UNABLE_TO_INFER_SCHEMA"):
            raise
        return None
    return bronze.filter(F.col("_landing_date") >= F.lit(first_day))


def events_since(bronze: DataFrame, first_day: date) -> DataFrame:
    """The rows of the events that happened on `first_day` or later: silver's input.

    Leaves out the events of older days that arrived late (their days are not rebuilt:
    TODO 8.4) and the rows without an event time (they fail the checks anyway; the
    quarantine keeps them, by arrival day).
    """
    # Midnight UTC as an aware datetime: the same instant whatever the session time zone
    first_instant = datetime(first_day.year, first_day.month, first_day.day, tzinfo=UTC)
    return bronze.filter(F.col("event_time") >= F.lit(first_instant))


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


def log_failures(quarantined: DataFrame) -> None:
    """How many quarantined rows break each data quality rule (a row counts once per rule)."""
    failures = failure_counts(quarantined).collect()  # one row per rule broken
    if not failures:
        logger.info("No row of the arrival days read fails the data quality checks")
    for row in failures:
        logger.warning("%s bronze rows quarantined: %s", row["rows"], row["rule"])


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    configure_logging()
    settings = load_settings()
    source = args.input or settings.bronze_events_uri
    target = args.output or settings.silver_events_uri
    quarantine_target = args.quarantine or settings.quarantine_events_uri
    first_day = datetime.now(UTC).date() - timedelta(days=args.days - 1)

    spark = build_spark("silver-events", settings)
    try:
        start = time.time()
        arrivals = read_bronze(spark, source, first_day)
        if arrivals is None:
            logger.info("Nothing in %s yet", source)
            return
        events = events_since(arrivals, first_day)
        products = read_latest_snapshot(spark, f"{settings.bronze_erp_uri}/products")
        categories = read_latest_snapshot(spark, f"{settings.bronze_erp_uri}/categories")
        silver = enrich_events(
            to_silver_events(events), products, categories, settings.user_hash_salt
        )
        # Replaces the event days built, one file per day
        lake.overwrite_partitions(silver, target, "event_date")
        logger.info("Wrote %s, event days since %s (%.1fs)", target, first_day, time.time() - start)
        # The rows failing the checks: every arrival day read, rebuilt (one file per day)
        quarantine = to_quarantine(arrivals)
        lake.overwrite_partitions(quarantine, quarantine_target, "_landing_date")
        logger.info("Wrote %s, arrival days since %s", quarantine_target, first_day)

        # What the run wrote, read back, next to the bronze rows it came from (both Parquet).
        # With the schema given: a first run without events leaves a table without data files
        written = (
            spark.read.schema(silver.schema)
            .parquet(target)
            .filter(F.col("event_date") >= F.lit(first_day))
        )
        in_bronze = dict(
            events.groupBy(F.to_date("event_time").alias("day")).count().collect()
        )  # one row per day
        for row in written.groupBy("event_date").count().orderBy("event_date").collect():
            logger.info(
                "%s: %s events from %s bronze rows (duplicates and failed rows left out)",
                row["event_date"],
                row["count"],
                in_bronze.get(row["event_date"], 0),
            )
        # The quarantine's days written, read back. With the schema given: a first run
        # without failed rows leaves a table without data files (no schema to read in them)
        quarantined = (
            spark.read.schema(quarantine.schema)
            .parquet(quarantine_target)
            .filter(F.col("_landing_date") >= F.lit(first_day))
        )
        log_failures(quarantined)
        # The key, unique in what was written: else the table is wrong, and the job fails
        check_unique(written, ["event_id"], target)
        logger.info("Checked: event_id unique in the days written")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
