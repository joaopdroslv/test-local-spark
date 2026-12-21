"""Smoke test of the lake: Spark writes, lists, reads back and deletes a small dataset, as
plain Parquet and as a Delta table.

    uv run python -m sales_pipeline.tools.check_lake

Run it after changing anything in the lake setup (endpoint, credentials, jars, RustFS
version). It exits with an error if any step fails, and cleans up after itself.
"""

import argparse
import logging
import time
import uuid

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sales_pipeline import lake
from sales_pipeline.config import load_settings
from sales_pipeline.logging_setup import configure_logging
from sales_pipeline.spark import build_spark

# Explicit name: a job runs as "__main__" (see CLAUDE.md, logging conventions)
logger = logging.getLogger("sales_pipeline.tools.check_lake")

ROWS = 1000


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bucket", default="landing", help="bucket to test (default: landing)")
    parser.add_argument(
        "--keep", action="store_true", help="don't delete the test data (to look at it)"
    )
    return parser.parse_args(argv)


def check_read_back(expected: DataFrame, actual: DataFrame) -> None:
    """Raise if `actual` doesn't hold exactly the rows of `expected`."""

    missing = expected.exceptAll(actual).count()
    extra = actual.exceptAll(expected).count()
    if missing or extra:
        raise RuntimeError(f"Read back differs: {missing} rows missing, {extra} unexpected")


def main(argv: list[str] | None = None) -> None:

    args = parse_args(argv)
    configure_logging()
    settings = load_settings()

    # A fresh folder per run, so concurrent or failed runs never collide. Directly at the
    # bucket root: S3 has no real folders, and when S3A deletes the last entry of a "folder"
    # it leaves an empty marker object behind so the parent still "exists"
    target = settings.lake_uri(args.bucket, f"_lake_check-{uuid.uuid4().hex[:12]}")
    delta_target = f"{target}-delta"
    logger.info("Lake endpoint: %s | target: %s", settings.lake_endpoint, target)

    spark = build_spark(app_name="check-lake", settings=settings)
    try:
        expected = spark.range(ROWS).withColumn("square", F.col("id") * F.col("id"))

        start = time.time()
        # 4 files: enough to exercise listing, few enough to be quick. With the default
        # (rename-based) committer, S3 write time grows with the number of files (TODO 9.7).
        # mode "error": fail instead of overwriting if the folder somehow exists
        expected.repartition(4).write.mode("error").parquet(target)
        logger.info("Write: %s rows in %.1fs", ROWS, time.time() - start)

        files = lake.list_files(spark=spark, uri=target)
        logger.info(
            "List: %s files (%s)", len(files), ", ".join(f.rsplit("/", 1)[1] for f in files)
        )
        if not any(f.endswith(".parquet") for f in files):
            raise RuntimeError(f"No Parquet file listed under {target}")

        actual = spark.read.parquet(target)
        check_read_back(expected=expected, actual=actual)
        logger.info("Read: %s rows, identical to what was written", actual.count())

        # The same rows as a Delta table: Parquet files plus the table's log (_delta_log/),
        # written and read through Delta's own storage layer
        start = time.time()
        expected.repartition(4).write.format("delta").mode("error").save(delta_target)
        commits = [
            f
            for f in lake.list_files(spark=spark, uri=f"{delta_target}/_delta_log")
            if f.endswith(".json")
        ]
        logger.info(
            "Delta write: %s commit(s) in the log, %.1fs", len(commits), time.time() - start
        )
        delta = spark.read.format("delta").load(delta_target)
        check_read_back(expected=expected, actual=delta)
        logger.info("Delta read: %s rows, identical to what was written", delta.count())

        logger.info("Lake check OK")
    finally:
        if not args.keep:
            for uri in (target, delta_target):
                lake.delete(spark=spark, uri=uri)
                logger.info("Cleanup: deleted %s", uri)
        spark.stop()


if __name__ == "__main__":
    main()
