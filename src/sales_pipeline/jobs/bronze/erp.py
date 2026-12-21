"""Snapshot the ERP's tables into bronze (Parquet): one full copy of each table per day.

    uv run python -m sales_pipeline.jobs.bronze.erp [--input DB] [--output URI]

Pull-based ingestion: Spark reads the ERP database directly through JDBC (read-only), nothing
goes through landing. Each table lands in s3a://bronze/erp/<table>/_snapshot_date=<today>/.
Keeping every day's snapshot answers "what did this product cost on day X", even after the
ERP changes it (a real ERP does, every day; ours never does yet).

Idempotent: a re-run on the same day replaces that day's snapshot; other days stay. Meant to
run once a day (TODO 10.5 schedules it).
"""

import argparse
import logging
import time
from datetime import UTC, datetime

from pyspark.sql import functions as F

from sales_pipeline import lake
from sales_pipeline.config import load_settings
from sales_pipeline.logging_setup import configure_logging
from sales_pipeline.sources import ERP_TABLES, read_erp_table
from sales_pipeline.spark import build_spark

# Explicit name: a job runs as "__main__" (see CLAUDE.md, logging conventions)
logger = logging.getLogger("sales_pipeline.jobs.bronze.erp")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--input", help="the ERP's SQLite file (default: <data_dir>/source/erp/erp.db)"
    )
    parser.add_argument("--output", help="bronze folder of the ERP (default: s3a://bronze/erp)")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:

    args = parse_args(argv)
    configure_logging()
    settings = load_settings()
    db_path = args.input or settings.erp_db_path
    target = args.output or settings.bronze_erp_uri
    snapshot_date = datetime.now(UTC).date()

    with build_spark(app_name="bronze-erp", settings=settings) as spark:
        for table in ERP_TABLES:
            start = time.time()
            snapshot = (
                read_erp_table(spark=spark, db_path=db_path, table=table)
                .withColumn("_snapshot_date", F.lit(snapshot_date))
                .withColumn("_ingested_at", F.current_timestamp())
            )
            lake.overwrite_partitions(df=snapshot, uri=f"{target}/{table}", column="_snapshot_date")
            # Today's is the latest snapshot: from today on is today's only
            written = lake.read_back(
                spark=spark,
                uri=f"{target}/{table}",
                schema=snapshot.schema,
                column="_snapshot_date",
                first=snapshot_date,
            )
            logger.info(
                "%s: %s rows -> %s/%s/_snapshot_date=%s (%.1fs)",
                table,
                written.count(),
                target,
                table,
                snapshot_date,
                time.time() - start,
            )


if __name__ == "__main__":
    main()
