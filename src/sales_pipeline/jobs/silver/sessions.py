"""Build the silver sessions table from the silver events, recent days at a time.

    uv run python -m sales_pipeline.jobs.silver.sessions [--days N] [--input URI] [--output URI]

Reads s3a://silver/events/, cuts each user's sessions into visits (transforms/sessions.py) and
writes s3a://silver/sessions/, one row per visit, partitioned by `session_date`: the day the
visit started (UTC). Then checks that `session_id` is unique in the days written
(quality/checks.py): a duplicate fails the job.

Idempotent like the events: each run rebuilds the visits that started in the last N days
(today included) and leaves the older ones alone. It reads one event day more than it
writes, so a visit that started the day before the window and went on after midnight is
seen whole, and left out (its own day is not rewritten); visits last hours at most (7.5 in
October), so one day is enough. Run it after the silver.events job: it reads what that job wrote.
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
from sales_pipeline.transforms.sessions import to_sessions

# Explicit name: a job runs as "__main__" (see CLAUDE.md, logging conventions)
logger = logging.getLogger("sales_pipeline.jobs.silver.sessions")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--days",
        type=int,
        default=2,
        help="days of visits to (re)build, today included (default: 2, today and yesterday)",
    )
    parser.add_argument("--input", help="silver events table (default: s3a://silver/events)")
    parser.add_argument("--output", help="silver sessions table (default: s3a://silver/sessions)")
    return parser.parse_args(argv)


def sessions_since(spark: SparkSession, source: str, first_day: date) -> DataFrame | None:
    """The visits that started on `first_day` or later, from the silver events in `source`;
    None if there are no events yet (no table, or one without data files, whose schema plain
    Parquet can't tell).

    Reads the events from the day before `first_day` on (a filter on the partition column:
    older days are never opened), so the visits started then are whole and can be told apart.
    """
    try:
        events = spark.read.parquet(source)
    except AnalysisException as error:
        if error.getCondition() not in ("PATH_NOT_FOUND", "UNABLE_TO_INFER_SCHEMA"):
            raise
        return None
    recent = events.filter(F.col("event_date") >= F.lit(first_day - timedelta(days=1)))
    return to_sessions(recent).filter(F.col("session_date") >= F.lit(first_day))


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    configure_logging()
    settings = load_settings()
    source = args.input or settings.silver_events_uri
    target = args.output or settings.silver_sessions_uri
    first_day = datetime.now(UTC).date() - timedelta(days=args.days - 1)

    spark = build_spark("silver-sessions", settings)
    try:
        start = time.time()
        sessions = sessions_since(spark, source, first_day)
        if sessions is None:
            logger.info("Nothing in %s yet", source)
            return
        # Replaces the days built, one file per day
        lake.overwrite_partitions(sessions, target, "session_date")
        logger.info("Wrote %s, visits since %s (%.1fs)", target, first_day, time.time() - start)

        # What the run wrote, read back. With the schema given: a first run without visits
        # leaves a table without data files
        written = (
            spark.read.schema(sessions.schema)
            .parquet(target)
            .filter(F.col("session_date") >= F.lit(first_day))
        )
        summary = written.groupBy("session_date").agg(
            F.count("*").alias("visits"), F.count_if("converted").alias("converted")
        )
        for row in summary.orderBy("session_date").collect():  # one row per day
            logger.info(
                "%s: %s visits, %s with a purchase",
                row["session_date"],
                row["visits"],
                row["converted"],
            )
        # The key, unique in what was written: else the table is wrong, and the job fails
        check_unique(written, ["session_id"], target)
        logger.info("Checked: session_id unique in the days written")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
