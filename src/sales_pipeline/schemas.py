"""Explicit schemas of the datasets the pipeline reads and writes.

Declaring the schema instead of letting Spark infer it:
- avoids an extra pass over the data just to guess the types (CSV / JSON inference);
- makes the job fail fast, or flag bad records, when the source changes its shape;
- documents the dataset contract in one place.

Nullability here is the *business* contract (which fields may legitimately be missing).
Spark does not enforce it on file reads (every column read from files becomes nullable),
so it is enforced by the data quality checks instead (Step 6).
"""

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# REES46 source files (data/source/rees46/*.csv.gz), in the order of their header line
REES46_COLUMNS = (
    "event_time",  # "2019-10-01 00:00:04 UTC"
    "event_type",  # view / cart / remove_from_cart / purchase
    "product_id",
    "category_id",
    "category_code",  # e.g. "electronics.smartphone"
    "brand",
    "price",  # "33.20"
    "user_id",
    "user_session",  # UUID
)

# The source files as they are: every column read as text, so profiling (TODO 4.2) checks
# each value itself instead of letting the reader coerce or null it. The typed schema of
# the events is the data contract's job (TODO 4.3).
REES46_CSV_SCHEMA = StructType([StructField(name, StringType()) for name in REES46_COLUMNS])

# Flat sales orders, one row per order, as written by `jobs/generate_data.py`.
# Retired in TODO 6.10, once gold on the REES46 events covers its analyses.
SALES_SCHEMA = StructType(
    [
        StructField("order_id", LongType(), nullable=False),
        StructField("order_ts", TimestampType(), nullable=False),
        # Location of the order
        StructField("city", StringType(), nullable=False),
        StructField("state", StringType(), nullable=False),
        StructField("country", StringType(), nullable=False),
        # What was sold
        StructField("product", StringType(), nullable=False),
        StructField("category", StringType(), nullable=False),
        StructField("channel", StringType(), nullable=False),  # online / store / marketplace
        # Null for anonymous walk-in store purchases
        StructField("customer_id", LongType(), nullable=True),
        StructField("quantity", IntegerType(), nullable=False),
        StructField("unit_price", DoubleType(), nullable=False),
        StructField("discount_pct", DoubleType(), nullable=False),  # 0.0 to 0.25
        StructField("total_amount", DoubleType(), nullable=False),
        # ~2% of orders are missing it
        StructField("payment_method", StringType(), nullable=True),
        StructField("status", StringType(), nullable=False),  # completed / cancelled / returned
    ]
)
