"""Ingest the landing events into the bronze table (Parquet), recent arrival days at a time.

    uv run python -m sales_pipeline.jobs.bronze.events [--days N] [--input URI] [--output URI]

Reads s3a://landing/events/ (gzipped JSON Lines, docs/data-contract.md) as text, keeps every
line with its parsed fields (transforms/bronze.py) and writes s3a://bronze/events/,
partitioned by `_landing_date`, the day the batch arrived in landing.

Idempotent: each run rewrites the bronze partitions of the arrival days it reads (the last
N, today included) and leaves the older ones alone, so running it twice, or after a crash,
never duplicates rows. Re-reading whole days is the simple way to never miss a batch (one
that arrived after the previous run, or around midnight); reading only what is new is
incremental processing (TODO Step 8). Landing keeps objects for LANDING_RETENTION_DAYS (7):
bronze is where the history stays.

Then reconciles: the bronze rows of the days written are exactly the landing lines read
(bronze drops nothing), or the job fails (quality/reconciliation.py).
"""

import argparse
import logging
import time
from datetime import date

from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, Observation, SparkSession
from pyspark.sql import functions as F

from sales_pipeline import lake
from sales_pipeline.config import load_settings
from sales_pipeline.jobs import window
from sales_pipeline.logging_setup import configure_logging
from sales_pipeline.quality.reconciliation import reconcile
from sales_pipeline.spark import build_spark
from sales_pipeline.transforms.bronze import to_bronze

# Explicit name: a job runs as "__main__" (see CLAUDE.md, logging conventions)
logger = logging.getLogger("sales_pipeline.jobs.bronze.events")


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
    (partition pruning): older days are never opened. Not `lake.read_table`: text has no
    schema to infer, so only a missing path means nothing yet.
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


def counted(lines: DataFrame) -> tuple[DataFrame, Observation]:
    """`lines`, counted (`rows`) by the query that reads them, once it has run.

    Counted as the write reads them, not by reading landing again after it: that would cost
    a second pass over the gzipped files, and count the batches the producer sent meanwhile.
    """

    seen = Observation("landing_lines")
    return lines.observe(seen, F.count("*").alias("rows")), seen


def log_summary(written: DataFrame) -> None:
    """One line per arrival day written: rows, corrupt ones, landing files."""

    summary = written.groupBy("_landing_date").agg(
        F.count("*").alias("rows"),
        F.count_if("_is_corrupt").alias("corrupt"),
        F.countDistinct("_source_file").alias("files"),
    )
    for row in summary.orderBy("_landing_date").collect():  # one row per day
        logger.info("%s: %s rows (%s corrupt) from %s files", *row)


def main(argv: list[str] | None = None) -> None:

    args = parse_args(argv)
    configure_logging()
    settings = load_settings()
    source = args.input or settings.landing_events_uri
    target = args.output or settings.bronze_events_uri
    # Arrival days are UTC (the producer names the folders after sent_at in UTC)
    first_day = window.first_day(args.days)

    with build_spark(app_name="bronze-events", settings=settings) as spark:
        start = time.time()
        lines = read_landing(spark=spark, source=source, first_day=first_day)
        if lines is None:
            logger.info("Nothing in %s yet", source)
            return
        lines, lines_seen = counted(lines)
        bronze = to_bronze(lines=lines, ingested_at=F.current_timestamp())
        # Replaces the arrival days read, one file per day (~1.4M events at real time)
        lake.overwrite_partitions(df=bronze, uri=target, column="_landing_date")
        logger.info(
            "Wrote %s, arrival days since %s (%.1fs)", target, first_day, time.time() - start
        )
        # Read back from bronze: cheap (Parquet, not gzipped JSON)
        written = lake.read_back(
            spark=spark, uri=target, schema=bronze.schema, column="_landing_date", first=first_day
        )
        log_summary(written)
        # Every line read is a bronze row: else lines were lost (or doubled), and the job fails
        reconcile(
            rows_in=lines_seen.get["rows"],
            read="landing lines read",
            rows_out={f"rows in {target}": written.count()},
        )


if __name__ == "__main__":
    main()
