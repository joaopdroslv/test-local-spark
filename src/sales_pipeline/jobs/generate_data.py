"""Generate synthetic sales orders (flat schema) and write them as Parquet.

    uv run python -m sales_pipeline.jobs.generate_data --rows 20000000

The data is deterministic: every random column uses a fixed seed, and Spark derives each
partition's random sequence from that seed plus the partition index. Same --rows and
--rows-per-partition give the same data on any machine and with any number of cores.
"""

import argparse
import logging
import time
from datetime import UTC, datetime

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from sales_pipeline.config import load_settings
from sales_pipeline.logging_setup import configure_logging
from sales_pipeline.schemas import SALES_SCHEMA
from sales_pipeline.spark import build_spark

# Explicit name instead of __name__: a job runs as the entrypoint (`python -m`,
# spark-submit), where __name__ is "__main__", which would make every job log as "__main__"
logger = logging.getLogger("sales_pipeline.jobs.generate_data")

DEFAULT_ROWS = 20_000_000
# Fixed partition size keeps per-task memory constant no matter how big the dataset gets
# (the Parquet writer buffers up to a 128MB row group per task before flushing)
DEFAULT_ROWS_PER_PARTITION = 1_000_000
NUM_CUSTOMERS = 500_000

# (city, state, country, weight)
CITIES = [
    ("New York", "NY", "United States", 12),
    ("Los Angeles", "CA", "United States", 10),
    ("Chicago", "IL", "United States", 8),
    ("Houston", "TX", "United States", 6),
    ("Seattle", "WA", "United States", 5),
    ("Miami", "FL", "United States", 5),
    ("Boston", "MA", "United States", 4),
    ("Denver", "CO", "United States", 3),
    ("Toronto", "ON", "Canada", 6),
    ("Vancouver", "BC", "Canada", 3),
    ("London", "England", "United Kingdom", 7),
    ("Manchester", "England", "United Kingdom", 2),
]

# (product, category, base_price, weight)
PRODUCTS = [
    ("laptop", "electronics", 1200.0, 5),
    ("smartphone", "electronics", 800.0, 10),
    ("tablet", "electronics", 600.0, 5),
    ("monitor", "electronics", 300.0, 6),
    ("headphones", "electronics", 150.0, 12),
    ("keyboard", "accessories", 80.0, 10),
    ("mouse", "accessories", 40.0, 14),
    ("webcam", "accessories", 90.0, 6),
    ("office chair", "furniture", 250.0, 4),
    ("desk", "furniture", 400.0, 3),
]

CHANNELS = [("online", 55), ("store", 30), ("marketplace", 15)]
PAYMENT_METHODS = [
    ("credit_card", 50),
    ("debit_card", 20),
    ("paypal", 15),
    ("bank_transfer", 10),
    ("gift_card", 5),
]
STATUSES = [("completed", 90), ("cancelled", 5), ("returned", 5)]
DISCOUNTS = [(0.0, 70), (0.05, 12), (0.10, 10), (0.15, 5), (0.25, 3)]

START_TS = int(datetime(2024, 1, 1, tzinfo=UTC).timestamp())
END_TS = int(datetime(2026, 1, 1, tzinfo=UTC).timestamp())


def weighted_draw(options: list[tuple], seed: int) -> Column:
    """Draw one value per row from (value, weight) pairs."""
    # Repeat each value by its weight, then draw uniformly from the expanded array
    expanded = [value for value, weight in options for _ in range(weight)]
    arr = F.array(*[F.lit(v) for v in expanded])
    # element_at is 1-indexed, hence the +1
    return F.element_at(arr, (F.floor(F.rand(seed) * len(expanded)) + 1).cast("int"))


def lookup(values: list, idx_col: str) -> Column:
    """Fetch an attribute from a catalog by the (0-based) index drawn for the row."""
    return F.element_at(F.array(*[F.lit(v) for v in values]), F.col(idx_col) + 1)


def build_sales(spark: SparkSession, rows: int, rows_per_partition: int) -> DataFrame:
    """Lazily build the synthetic sales DataFrame (nothing runs until it is written)."""
    num_partitions = max(1, rows // rows_per_partition)
    df = (
        # ids 0..rows-1, already distributed into partitions
        spark.range(0, rows, 1, num_partitions)
        .withColumnRenamed("id", "order_id")
        .withColumn(
            "order_ts",
            F.timestamp_seconds(F.lit(START_TS) + (F.rand(1) * (END_TS - START_TS)).cast("long")),
        )
        # Pick catalog rows by index so related columns stay consistent (city -> state -> country)
        .withColumn("_city_idx", weighted_draw([(i, c[3]) for i, c in enumerate(CITIES)], 2))
        .withColumn("_product_idx", weighted_draw([(i, p[3]) for i, p in enumerate(PRODUCTS)], 3))
        .withColumn("city", lookup([c[0] for c in CITIES], "_city_idx"))
        .withColumn("state", lookup([c[1] for c in CITIES], "_city_idx"))
        .withColumn("country", lookup([c[2] for c in CITIES], "_city_idx"))
        .withColumn("product", lookup([p[0] for p in PRODUCTS], "_product_idx"))
        .withColumn("category", lookup([p[1] for p in PRODUCTS], "_product_idx"))
        .withColumn("channel", weighted_draw(CHANNELS, 4))
        # Skewed towards low ids: a few customers place most of the orders.
        # Walk-in store purchases are sometimes anonymous (null customer).
        .withColumn(
            "customer_id",
            F.when(
                ~((F.col("channel") == "store") & (F.rand(5) < 0.2)),
                (F.pow(F.rand(6), 3) * NUM_CUSTOMERS).cast("long") + 1,
            ),
        )
        # Mostly 1 unit per order, occasionally up to 5
        .withColumn("quantity", (F.pow(F.rand(7), 3) * 5).cast("int") + 1)
        # Base price with +-10% noise
        .withColumn(
            "unit_price",
            F.round(
                lookup([p[2] for p in PRODUCTS], "_product_idx") * (0.9 + F.rand(8) * 0.2),
                2,
            ),
        )
        .withColumn("discount_pct", weighted_draw(DISCOUNTS, 9))
        .withColumn(
            "total_amount",
            F.round(F.col("quantity") * F.col("unit_price") * (1 - F.col("discount_pct")), 2),
        )
        # ~2% of orders are missing the payment method
        .withColumn(
            "payment_method",
            F.when(F.rand(10) >= 0.02, weighted_draw(PAYMENT_METHODS, 11)),
        )
        .withColumn("status", weighted_draw(STATUSES, 12))
    )
    # Output exactly the declared contract: its columns, in its order
    return df.select(*SALES_SCHEMA.fieldNames())


def check_schema(df: DataFrame) -> None:
    """Fail fast if the generated columns drift from SALES_SCHEMA (names, order, types).

    Nullability is not compared: Spark infers it from the expressions (see schemas.py).
    """
    expected = [(f.name, f.dataType) for f in SALES_SCHEMA.fields]
    actual = [(f.name, f.dataType) for f in df.schema.fields]
    if actual != expected:
        raise ValueError(f"Generated schema drifted from SALES_SCHEMA:\n{actual}\n!=\n{expected}")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--rows", type=int, default=DEFAULT_ROWS, help="number of orders (default: %(default)s)"
    )
    parser.add_argument(
        "--rows-per-partition",
        type=int,
        default=DEFAULT_ROWS_PER_PARTITION,
        help="rows per partition / output file (default: %(default)s)",
    )
    parser.add_argument(
        "--output", help="output path (default: SALES_PIPELINE_DATA_DIR/sales_parquet)"
    )
    args = parser.parse_args(argv)
    if args.rows < 1 or args.rows_per_partition < 1:
        parser.error("--rows and --rows-per-partition must be positive")
    return args


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    configure_logging()
    settings = load_settings()
    output = args.output or settings.sales_path

    spark = build_spark("generate-data", settings)
    try:
        df = build_sales(spark, args.rows, args.rows_per_partition)
        check_schema(df)

        logger.info("Generating %s rows into %s", f"{args.rows:,}", output)
        start = time.time()
        df.write.mode("overwrite").parquet(output)
        logger.info("Done in %.1fs", time.time() - start)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
