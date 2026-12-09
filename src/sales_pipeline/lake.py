"""File operations on the lake (list, delete) through Hadoop's FileSystem API.

Spark reads and writes DataFrames, but it has no public Python API to list or delete
files. Hadoop's FileSystem does, and it is the same layer Spark uses for s3a:// (and for
local paths), so these helpers work on any URI Spark can read. They reach the JVM through
py4j (`spark._jvm`), the bridge PySpark itself is built on.
"""

from pyspark.sql import SparkSession


def _filesystem(spark: SparkSession, uri: str):
    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path(uri)
    return path, path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())


def list_files(spark: SparkSession, uri: str) -> list[str]:
    """URIs of the files under `uri`, recursively, sorted."""
    path, fs = _filesystem(spark, uri)
    files = []
    iterator = fs.listFiles(path, True)
    while iterator.hasNext():
        files.append(iterator.next().getPath().toString())
    return sorted(files)


def delete(spark: SparkSession, uri: str) -> bool:
    """Delete `uri` and everything under it. True if something was deleted."""
    path, fs = _filesystem(spark, uri)
    return bool(fs.delete(path, True))
