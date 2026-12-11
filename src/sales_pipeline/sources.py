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


# The ERP's tables (docs/data-contract.md, second part; tests/test_schemas.py checks them)
ERP_TABLES = ("categories", "suppliers", "products", "shipping_rates")

# Columns the ERP declares BIGINT. sqlite-jdbc reports them as unsigned, which Spark reads
# as decimal(20,0): the JDBC option customSchema makes them plain bigint (checked against
# the contract by tests/test_schemas.py)
ERP_BIGINT_COLUMNS = {
    "categories": ("category_id",),
    "products": ("product_id", "category_id"),
}

# Read-only (sqlite-jdbc's open_mode=1): a data platform reads a source, it never writes to it
ERP_JDBC_PROPERTIES = {"driver": "org.sqlite.JDBC", "open_mode": "1"}

# Tables read in parallel: (numeric column, partitions). The rest are a few hundred rows
ERP_PARTITIONED_READS = {"products": ("product_id", 4)}


def read_erp_table(spark: SparkSession, db_path: str, table: str) -> DataFrame:
    """One table of the ERP database (SQLite), read whole through JDBC, read-only.

    The connection is read-only (ERP_JDBC_PROPERTIES): a bug here can't change the ERP.
    """
    url = f"jdbc:sqlite:{db_path}"
    properties = dict(ERP_JDBC_PROPERTIES)
    if table in ERP_BIGINT_COLUMNS:
        properties["customSchema"] = ", ".join(f"{c} BIGINT" for c in ERP_BIGINT_COLUMNS[table])

    if table not in ERP_PARTITIONED_READS:
        return spark.read.jdbc(url, table, properties=properties)

    # Parallel read: Spark splits [lowerBound, upperBound] of the column into equal value
    # ranges, one query each (WHERE column >= ... AND column < ...). The bounds only shape
    # the ranges, they filter nothing; rows are balanced only if values are evenly spread
    column, partitions = ERP_PARTITIONED_READS[table]
    # On an empty table min / max are NULL: read it in one go. (count first on purpose: a
    # query whose first column is an untyped NULL fails inside sqlite-jdbc under Spark,
    # "column -1 out of bounds", verified)
    bounds = spark.read.jdbc(
        url,
        f"(SELECT count(*) AS n, min({column}) AS lo, max({column}) AS hi FROM {table}) AS b",
        properties=ERP_JDBC_PROPERTIES,
    ).first()
    if bounds["n"] == 0:
        return spark.read.jdbc(url, table, properties=properties)
    return spark.read.jdbc(
        url,
        table,
        column=column,
        lowerBound=int(bounds["lo"]),
        upperBound=int(bounds["hi"]),
        numPartitions=partitions,
        properties=properties,
    )
