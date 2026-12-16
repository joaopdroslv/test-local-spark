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
    DecimalType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# The events the producer delivers to s3a://landing/events/ (gzipped JSON Lines): the
# "Fields" table of docs/data-contract.md in code; tests/test_schemas.py keeps them equal.
LANDING_EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), nullable=False),  # "2019-Oct:17"
        StructField("event_time", TimestampType(), nullable=False),  # replay time, UTC
        StructField("event_type", StringType(), nullable=False),
        StructField("product_id", LongType(), nullable=False),
        StructField("category_id", LongType(), nullable=False),
        StructField("category_code", StringType(), nullable=True),
        StructField("brand", StringType(), nullable=True),
        StructField("price", DecimalType(10, 2), nullable=False),
        StructField("user_id", LongType(), nullable=False),
        StructField("user_session", StringType(), nullable=True),
        StructField("sent_at", TimestampType(), nullable=False),  # when the batch was written
    ]
)
