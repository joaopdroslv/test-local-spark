"""Build the simulated ERP database (SQLite) from the products seen in the REES46 events.

    uv run python -m sales_pipeline.jobs.build_erp [--input DIR] [--output FILE]

Creates data/source/erp/erp.db from scratch (TODO 4.4): categories, suppliers, products
(cost, weight, dimensions) and the carrier's shipping rates. Deterministic: the same
source files always give the same database. Run once, after downloading the source; it
reads the .csv.gz files once (several minutes: gzip is one core per file).
"""

import argparse
import logging
import time

from pyspark import StorageLevel
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from sales_pipeline import erp
from sales_pipeline.config import load_settings
from sales_pipeline.logging_setup import configure_logging
from sales_pipeline.sources import read_rees46
from sales_pipeline.spark import build_spark
from sales_pipeline.transforms import erp as erp_tables
from sales_pipeline.transforms.source_profile import parse_events

# Explicit name: a job runs as "__main__" (see CLAUDE.md, logging conventions)
logger = logging.getLogger("sales_pipeline.jobs.build_erp")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--input", help="folder with the .csv.gz files (default: <data_dir>/source/rees46)"
    )
    parser.add_argument(
        "--output", help="SQLite file to create (default: <data_dir>/source/erp/erp.db)"
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    configure_logging()
    settings = load_settings()
    source = args.input or settings.rees46_dir
    db_path = args.output or settings.erp_db_path
    url = erp.jdbc_url(db_path)

    spark = build_spark("build-erp", settings)
    try:
        start = time.time()
        events = parse_events(read_rees46(spark, source))
        # ~243K products: small enough for memory, and both tables below are built from it
        catalog = erp_tables.product_catalog(events).persist(StorageLevel.MEMORY_AND_DISK)
        logger.info("%s products seen in %s (%.1fs)", catalog.count(), source, time.time() - start)

        categories = erp_tables.categories(catalog)
        tables: dict[str, DataFrame] = {
            "categories": categories,
            "suppliers": erp_tables.suppliers(spark),
            "products": erp_tables.products(catalog, categories),
            "shipping_rates": erp_tables.shipping_rates(spark),
        }

        # The ERP owns its schema: create the tables first, then Spark only appends rows
        erp.create_database(db_path)
        for table in erp.TABLES:
            step_start = time.time()
            # coalesce(1): SQLite allows a single writer at a time
            tables[table].coalesce(1).write.mode("append").jdbc(
                url, table, properties=erp.JDBC_PROPERTIES
            )
            logger.info("Wrote %s in %.1fs", table, time.time() - step_start)
        catalog.unpersist()

        if violations := erp.foreign_key_violations(db_path):
            raise RuntimeError(f"Foreign key violations in {db_path}: {violations[:10]}")

        # Read the database back through JDBC: what the pipeline will see (TODO 6.1b)
        back = {t: spark.read.jdbc(url, t, properties=erp.JDBC_PROPERTIES) for t in erp.TABLES}
        for table, df in back.items():
            logger.info("%s: %s rows", table, df.count())
        print(f"\n=== Products per department ({db_path})")
        (
            back["products"]
            .join(back["categories"], "category_id")
            .groupBy("department")
            .agg(
                F.count("*").alias("products"),
                F.countDistinct("supplier_id").alias("suppliers"),
                F.round(F.avg("unit_cost"), 2).alias("avg_unit_cost"),
                F.round(F.avg("weight_kg"), 2).alias("avg_weight_kg"),
                F.count_if(F.col("unit_cost") == 0).alias("zero_cost"),
            )
            .orderBy(F.desc("products"))
            .show(truncate=False)
        )
        logger.info("ERP built in %.1fs", time.time() - start)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
