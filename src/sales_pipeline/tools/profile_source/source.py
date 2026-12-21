"""The REES46 source files as they are, for profiling: every column read as text.

The pipeline never reads these files (the producer replays them into landing); only this
tool does, to check each raw value itself instead of letting the reader coerce or null it.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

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

# Every column as text: profiling (TODO 4.2) checks each value itself. The typed schema of
# the events is the data contract's job (TODO 4.3, LANDING_EVENT_SCHEMA)
REES46_CSV_SCHEMA = StructType([StructField(name, StringType()) for name in REES46_COLUMNS])


def read_rees46(spark: SparkSession, path: str) -> DataFrame:
    """The REES46 .csv.gz files under `path`, every column as text, plus `file` (source file).

    gzip can't be split: each file is read by one task on one core, so a job that queries
    the result more than once should cache it (see __main__.py).
    """

    return (
        spark.read.schema(REES46_CSV_SCHEMA)
        .option("header", True)
        # Check the header line against the schema's column names (by default, with an
        # explicit schema, Spark just skips the header without looking at it)
        .option("enforceSchema", False)
        # Every column is text, so the only possible parse error is a malformed line
        # (wrong number of fields, broken quotes): fail instead of nulling it silently
        .option("mode", "FAILFAST")
        # Only finished downloads: never a leftover <file>.part
        .option("pathGlobFilter", "*.csv.gz")
        .csv(path)
        # _metadata: hidden column of file sources (the file each row came from)
        .withColumn("file", F.col("_metadata.file_name"))
    )
