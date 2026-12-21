"""Build the simulated ERP database (SQLite) from the products seen in the REES46 events.

    uv run build-erp [--input DIR] [--output FILE]

Creates data/source/erp/erp.db from scratch (TODO 4.4): categories, suppliers, products
(cost, weight, dimensions) and the carrier's shipping rates. Deterministic: the same
source files always give the same database. Run once, after downloading the source; it
reads the .csv.gz files once (several minutes: gzip is one core per file).

The ERP is a simulated source system, not part of the data platform: it uses Spark only
to aggregate 177M events into a product catalog, and nothing from the pipeline
(sales_pipeline). The pipeline reads the database it creates (TODO 6.1b).
"""

import argparse
import glob
import logging
import os
import time

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from simulated_erp import database as erp
from simulated_erp import tables as erp_tables

# Explicit name: with `python -m` the module runs as "__main__"
logger = logging.getLogger("simulated_erp.build")

# Where the devcontainer image puts the sqlite-jdbc driver (.devcontainer/Dockerfile)
DEFAULT_JDBC_JARS = "/opt/spark/extra-jars/sqlite-jdbc-*.jar"

# The source columns, typed. The source has no invalid values (TODO 4.2 findings), so a
# typed read is enough here; FAILFAST stops the build if that ever changes
SOURCE_SCHEMA = (
    "event_time timestamp, event_type string, product_id bigint, category_id bigint, "
    "category_code string, brand string, price decimal(10,2), user_id bigint, "
    "user_session string"
)


def read_events(spark: SparkSession, path: str) -> DataFrame:
    """The REES46 .csv.gz files under `path`, typed (`event_time` is `... HH:mm:ss UTC`)."""

    return (
        spark.read.schema(SOURCE_SCHEMA)
        .option("header", True)
        .option("enforceSchema", False)  # check the header's column names
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss z")
        .option("mode", "FAILFAST")
        .option("pathGlobFilter", "*.csv.gz")  # never a leftover <file>.part
        .csv(path)
    )


def build_spark() -> SparkSession:
    """A local session with the SQLite JDBC driver (ERP_JDBC_JARS, a glob, overrides it)."""

    pattern = os.environ.get("ERP_JDBC_JARS", DEFAULT_JDBC_JARS)
    jars = sorted(glob.glob(pattern))
    if not jars:
        raise FileNotFoundError(f"No sqlite-jdbc jar matches {pattern!r} (set ERP_JDBC_JARS)")
    spark = (
        SparkSession.builder.appName("build-erp")
        .config("spark.jars", ",".join(jars))
        # local mode: the driver's heap is the whole "cluster"; 177M events need more than 1g
        .config("spark.driver.memory", "4g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--input", default="data/source/rees46", help="folder with the .csv.gz files"
    )
    parser.add_argument(
        "--output", default="data/source/erp/erp.db", help="SQLite file to create (replaced)"
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:

    args = parse_args(argv)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)-8s %(name)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    source, db_path = args.input, args.output
    url = erp.jdbc_url(db_path)

    spark = build_spark()
    try:
        start = time.time()
        events = read_events(spark=spark, path=source)
        # ~243K products: small enough for memory, and both tables below are built from it
        catalog = erp_tables.product_catalog(events).persist(StorageLevel.MEMORY_AND_DISK)
        logger.info("%s products seen in %s (%.1fs)", catalog.count(), source, time.time() - start)

        categories = erp_tables.categories(catalog)
        tables: dict[str, DataFrame] = {
            "categories": categories,
            "suppliers": erp_tables.suppliers(spark),
            "products": erp_tables.products(catalog=catalog, categories=categories),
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
