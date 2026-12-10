"""Profile the REES46 source files: what the data really looks like, before building on it.

    uv run python -m sales_pipeline.jobs.profile_source [--input DIR] [--top N]

Prints, for the data contract (TODO 4.3): rows per file and event type, time range and
whether each file is sorted by event_time, nulls / invalid values / distinct values per
column, exact duplicate rows, the price distribution and the most active users, products
and sessions (skew). Takes several minutes over the 3 months (~177M rows).
"""

import argparse
import logging
import time

from pyspark import StorageLevel
from pyspark.sql import functions as F

from sales_pipeline.config import load_settings
from sales_pipeline.logging_setup import configure_logging
from sales_pipeline.schemas import REES46_CSV_SCHEMA
from sales_pipeline.spark import build_spark
from sales_pipeline.transforms.source_profile import (
    column_profile,
    duplicate_rows,
    file_summary,
    parse_events,
    price_stats,
    time_order,
    top_values,
)

# Explicit name: a job runs as "__main__" (see CLAUDE.md, logging conventions)
logger = logging.getLogger("sales_pipeline.jobs.profile_source")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--input", help="folder with the .csv.gz files (default: <data_dir>/source/rees46)"
    )
    parser.add_argument("--top", type=int, default=10, help="rows in the skew tables (10)")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    configure_logging()
    settings = load_settings()
    source = args.input or settings.rees46_dir

    spark = build_spark("profile-source", settings)
    try:
        raw = (
            spark.read.schema(REES46_CSV_SCHEMA)
            .option("header", True)
            # Check the header line against the schema's column names (by default, with
            # an explicit schema, Spark just skips the header without looking at it)
            .option("enforceSchema", False)
            # Every column is text, so the only possible parse error is a malformed line
            # (wrong number of fields, broken quotes): fail instead of nulling it silently
            .option("mode", "FAILFAST")
            # Only finished downloads: never a leftover <file>.part
            .option("pathGlobFilter", "*.csv.gz")
            .csv(source)
            # _metadata: hidden column of file sources (the file each row came from)
            .withColumn("file", F.col("_metadata.file_name"))
            # Increasing in file order: each .csv.gz is read start to end by one task
            .withColumn("row_id", F.monotonically_increasing_id())
        )
        logger.info("Reading %s: %s partitions", source, raw.rdd.getNumPartitions())

        # gzip can't be split: each file is read by one task, on one core, and parsing it
        # takes minutes. So: read once, spread the rows over every core (repartition) and
        # keep them on local disk (persist), so each analysis below starts from there.
        # DISK_ONLY because ~177M rows don't fit in the driver's memory.
        partitions = spark.sparkContext.defaultParallelism * 4
        raw = raw.repartition(partitions).persist(StorageLevel.DISK_ONLY)
        start = time.time()
        rows = raw.count()  # an action: reads the files and fills the cache
        logger.info(
            "Read and cached %s rows in %s partitions in %.1fs",
            rows,
            partitions,
            time.time() - start,
        )

        events = parse_events(raw)
        profiles = [
            (
                "Files",
                file_summary(events)
                .join(time_order(events), "file")
                .orderBy("first_event"),  # a join doesn't keep the order of its inputs
            ),
            ("Columns", column_profile(raw)),
            ("Exact duplicate rows", duplicate_rows(raw)),
            ("Price", price_stats(events)),
            (f"Top {args.top} users", top_values(events, "user_id", args.top)),
            (f"Top {args.top} products", top_values(events, "product_id", args.top)),
            (f"Top {args.top} sessions", top_values(events, "user_session", args.top)),
        ]
        for title, profile in profiles:
            # The profile is the job's output: stdout, not the log
            print(f"\n=== {title}")
            step_start = time.time()
            profile.show(truncate=False)
            logger.info("%s took %.1fs", title, time.time() - step_start)

        raw.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
