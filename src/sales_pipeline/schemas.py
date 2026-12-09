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
