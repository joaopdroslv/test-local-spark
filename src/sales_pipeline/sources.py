"""Readers of the source systems, shared by the jobs that read them."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from sales_pipeline.schemas import REES46_CSV_SCHEMA


def read_rees46(spark: SparkSession, path: str) -> DataFrame:
    """The REES46 .csv.gz files under `path`, every column as text, plus `file` (source file).

    gzip can't be split: each file is read by one task on one core, so a job that queries
    the result more than once should cache it (see jobs/profile_source.py).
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
