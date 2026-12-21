"""Readers of the source systems the pipeline pulls from (the ERP, through JDBC)."""

from pyspark.sql import DataFrame, SparkSession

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
