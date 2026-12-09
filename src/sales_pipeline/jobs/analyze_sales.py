"""Run the 5 sales analyses over the generated orders and print the results.

    uv run python -m sales_pipeline.jobs.analyze_sales
    SALES_PIPELINE_SPARK_MASTER='local[4]' uv run python -m sales_pipeline.jobs.analyze_sales

The results are printed (stdout); nothing is persisted yet (the gold layer comes in Step 6).
Use --keep-ui to keep the Spark UI (http://localhost:4040) up after the run to inspect
the jobs, stages and query plans.
"""

import argparse
import logging
import time
from collections.abc import Callable

from pyspark.sql import DataFrame

from sales_pipeline.config import load_settings
from sales_pipeline.logging_setup import configure_logging
from sales_pipeline.schemas import SALES_SCHEMA
from sales_pipeline.spark import build_spark
from sales_pipeline.transforms.sales_analytics import (
    channel_status_rates,
    monthly_revenue_by_category,
    revenue_by_city,
    top_customers,
    top_products_by_country,
)

# Explicit name: a job runs as "__main__" (see CLAUDE.md, logging conventions)
logger = logging.getLogger("sales_pipeline.jobs.analyze_sales")

ANALYSES: list[tuple[str, Callable[[DataFrame], DataFrame]]] = [
    ("Revenue by city", revenue_by_city),
    ("Top 3 products per country", lambda sales: top_products_by_country(sales, top_n=3)),
    ("Monthly revenue per category", monthly_revenue_by_category),
    ("Cancellations and returns per channel", channel_status_rates),
    ("Top customers", top_customers),
]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--input", help="sales Parquet path (default: SALES_PIPELINE_DATA_DIR/sales_parquet)"
    )
    parser.add_argument(
        "--keep-ui",
        action="store_true",
        help="wait for Enter before exiting, to keep the Spark UI available",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    configure_logging()
    settings = load_settings()
    source = args.input or settings.sales_path

    spark = build_spark("analyze-sales", settings)
    try:
        # Explicit schema: fail at read time if the files don't match the contract.
        # Parquet is columnar, so each analysis only reads the columns it uses.
        sales = spark.read.schema(SALES_SCHEMA).parquet(source)
        logger.info(
            "Reading %s | master: %s | file partitions: %s",
            source,
            spark.sparkContext.master,
            sales.rdd.getNumPartitions(),
        )

        start = time.time()
        for title, analysis in ANALYSES:
            # Transformations are lazy: the analysis only runs at show(), the action.
            # The results are the job's output, so they go to stdout, not to the log.
            print(f"\n=== {title}")
            step_start = time.time()
            analysis(sales).show(truncate=False)
            logger.info("%s took %.1fs", title, time.time() - step_start)
        logger.info("All analyses done in %.1fs", time.time() - start)

        if args.keep_ui:
            logger.info("Spark UI at %s", spark.sparkContext.uiWebUrl)
            try:
                input("Press Enter to exit...")
            except EOFError:  # no interactive stdin (e.g. in a container or a scheduler)
                pass
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
