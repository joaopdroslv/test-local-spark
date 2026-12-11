"""Ingest the landing events into the bronze table (Parquet), recent arrival days at a time.

    uv run python -m sales_pipeline.jobs.ingest_bronze [--days N] [--input URI] [--output URI]

Reads s3a://landing/events/ (gzipped JSON Lines, docs/data-contract.md) as text, keeps every
line with its parsed fields (transforms/bronze.py) and writes s3a://bronze/events/,
partitioned by `_landing_date`, the day the batch arrived in landing.

Idempotent: each run rewrites the bronze partitions of the arrival days it reads (the last
N, today included) and leaves the older ones alone, so running it twice, or after a crash,
never duplicates rows. Re-reading whole days is the simple way to never miss a batch (one
that arrived after the previous run, or around midnight); reading only what is new is
incremental processing (TODO Step 8). Landing keeps objects for LANDING_RETENTION_DAYS (7):
bronze is where the history stays.
"""

import argparse
import logging
import time
from datetime import UTC, date, datetime, timedelta

from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from sales_pipeline.config import load_settings
from sales_pipeline.logging_setup import configure_logging
from sales_pipeline.spark import build_spark
from sales_pipeline.transforms.bronze import to_bronze

# Explicit name: a job runs as "__main__" (see CLAUDE.md, logging conventions)
logger = logging.getLogger("sales_pipeline.jobs.ingest_bronze")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--days",
        type=int,
        default=2,
        help="arrival days to (re)ingest, today included (default: 2, today and yesterday; "
        "keep it below the landing retention, 7)",
    )
    parser.add_argument("--input", help="landing events (default: s3a://landing/events)")
    parser.add_argument("--output", help="bronze events table (default: s3a://bronze/events)")
    return parser.parse_args(argv)


def read_landing(spark: SparkSession, source: str, first_day: date) -> DataFrame | None:
    """The landing lines that arrived on `first_day` or later; None if landing is empty.

    As text: one row per line, whatever it holds. The `date=` / `hour=` folders become
    `date` / `hour` columns, and the filter on `date` is applied to the folder names
    (partition pruning): older days are never opened.
    """
    try:
        lines = spark.read.text(source)
    except AnalysisException as error:
        if error.getCondition() != "PATH_NOT_FOUND":
            raise
        return None
    return lines.withColumn("_source_file", F.col("_metadata.file_path")).filter(
        F.col("date") >= F.lit(first_day)
    )


def write_bronze(bronze: DataFrame, target: str) -> None:
    """Write `bronze`, replacing only the `_landing_date` partitions it contains."""
    (
        # One file per arrival day: a day is ~1.4M events at real time (~100 MB of
        # Parquet), and few files keep both S3 commits and later reads fast (TODO 6.8)
        bronze.repartition("_landing_date")
        .write.mode("overwrite")
        # dynamic: overwrite only the partitions this run writes; with the default
        # ("static"), mode overwrite would delete the whole table first
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy("_landing_date")
        .parquet(target)
    )


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    configure_logging()
    settings = load_settings()
    source = args.input or settings.landing_events_uri
    target = args.output or settings.bronze_events_uri
    # Arrival days are UTC (the producer names the folders after sent_at in UTC)
    first_day = datetime.now(UTC).date() - timedelta(days=args.days - 1)

    spark = build_spark("ingest-bronze", settings)
    try:
        start = time.time()
        lines = read_landing(spark, source, first_day)
        if lines is None:
            logger.info("Nothing in %s yet", source)
            return
        write_bronze(to_bronze(lines, F.current_timestamp()), target)
        logger.info(
            "Wrote %s, arrival days since %s (%.1fs)", target, first_day, time.time() - start
        )

        # What the run wrote, read back from bronze (cheap: Parquet, not gzipped JSON)
        written = spark.read.parquet(target).filter(F.col("_landing_date") >= F.lit(first_day))
        for row in (
            written.groupBy("_landing_date")
            .agg(
                F.count("*").alias("rows"),
                F.count_if("_is_corrupt").alias("corrupt"),
                F.countDistinct("_source_file").alias("files"),
            )
            .orderBy("_landing_date")
            .collect()  # one row per day
        ):
            logger.info(
                "%s: %s rows (%s corrupt) from %s files",
                row["_landing_date"],
                row["rows"],
                row["corrupt"],
                row["files"],
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
