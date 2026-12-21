"""Lake I/O helpers: reading a table that may not exist yet, reading back what a job wrote,
partitioned writes, and file operations (list, delete) through Hadoop's FileSystem API.

Spark reads and writes DataFrames, but it has no public Python API to list or delete
files. Hadoop's FileSystem does, and it is the same layer Spark uses for s3a:// (and for
local paths), so these helpers work on any URI Spark can read. They reach the JVM through
py4j (`spark._jvm`), the bridge PySpark itself is built on.
"""

from datetime import date

from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

# What reading a Parquet table with nothing in it yet raises: no table at all, or one written
# without rows (only `_SUCCESS`: plain Parquet keeps its schema in the data files)
_NOTHING_YET = ("PATH_NOT_FOUND", "UNABLE_TO_INFER_SCHEMA")


def read_table(spark: SparkSession, uri: str) -> DataFrame | None:
    """The Parquet table at `uri`, or None when there is nothing in it yet (no table, or one
    without data files). Other errors are raised.

    Spark checks the path when the DataFrame is created, not lazily: the None is known here.
    """

    try:
        return spark.read.parquet(uri)
    except AnalysisException as error:
        if error.getCondition() not in _NOTHING_YET:
            raise
        return None


def read_back(
    spark: SparkSession,
    uri: str,
    schema: StructType,
    column: str | None = None,
    first: date | None = None,
) -> DataFrame:
    """What a job has just written to `uri`, read back with the `schema` it wrote; with
    `column`, only the partitions from `first` on (the ones a run rebuilds; the others are
    never opened).

    The schema is given because a write of no rows leaves no data files to read it from.
    """

    table = spark.read.schema(schema).parquet(uri)
    if column is None:
        return table
    return table.filter(F.col(column) >= F.lit(first))


def _filesystem(spark: SparkSession, uri: str):

    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path(uri)
    return path, path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())


def list_files(spark: SparkSession, uri: str) -> list[str]:
    """URIs of the files under `uri`, recursively, sorted."""

    path, fs = _filesystem(spark=spark, uri=uri)
    files = []
    iterator = fs.listFiles(path, True)
    while iterator.hasNext():
        files.append(iterator.next().getPath().toString())
    return sorted(files)


def delete(spark: SparkSession, uri: str) -> bool:
    """Delete `uri` and everything under it. True if something was deleted."""

    path, fs = _filesystem(spark=spark, uri=uri)
    return bool(fs.delete(path, True))


def overwrite_partitions(df: DataFrame, uri: str, column: str) -> None:
    """Write `df` as Parquet partitioned by `column`, replacing only the partitions it has.

    Re-running a write for the same partition values replaces them instead of adding copies
    (idempotent), and the other partitions stay. With the default partitionOverwriteMode
    ("static"), mode("overwrite") would delete the whole table first. One file per
    partition: few files keep both S3 commits and later reads fast (TODO 6.8).
    """

    (
        df.repartition(column)
        .write.mode("overwrite")
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy(column)
        .parquet(uri)
    )


def overwrite(df: DataFrame, uri: str) -> None:
    """Write `df` as Parquet in one file, replacing the whole table at `uri`.

    For small tables rebuilt whole on each run. Not atomic with plain Parquet: the old files
    are deleted before the new one is committed, so a reader in between sees an empty or
    missing table (table formats swap versions in one step, Step 7). `uri` must never be a
    table `df` reads: Spark doesn't refuse, it deletes the table, then fails reading the
    files it just deleted, and the table is lost.
    """

    df.coalesce(1).write.mode("overwrite").parquet(uri)
