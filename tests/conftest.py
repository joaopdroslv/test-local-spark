"""Shared pytest fixtures.

Starting a SparkSession takes seconds (it boots a JVM), so the whole test run shares one
session (scope="session"). Tests must therefore never change global state on it.
"""

import glob
from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from sales_pipeline.config import Settings
from sales_pipeline.spark import build_spark

# Jars baked into the devcontainer image: the SQLite JDBC driver (the ERP reader's tests) and
# Delta Lake (build_spark configures every session for it). The s3a jars stay out: unit tests
# never touch the lake, and they slow the JVM's start
TEST_JARS = ",".join(
    sorted(
        glob.glob("/opt/spark/extra-jars/sqlite-jdbc-*.jar")
        + glob.glob("/opt/spark/extra-jars/delta-*.jar")
    )
)


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:

    # Explicit settings instead of load_settings(): tests must not depend on the
    # SALES_PIPELINE_* variables of whoever runs them
    settings = Settings(
        data_dir=str(tmp_path_factory.mktemp("data")),
        driver_memory="1g",
        spark_master="local[1]",  # one core: deterministic task order, plenty for tiny data
        log_level="INFO",
        spark_log_level="ERROR",
        spark_jars=TEST_JARS,
        # Unit tests never touch the lake; an unreachable endpoint makes any attempt fail fast
        lake_endpoint="http://lake.invalid:9000",
        lake_access_key="test",
        lake_secret_key="test",
        user_hash_salt="test",
    )
    session = build_spark(app_name="sales-pipeline-tests", settings=settings)

    # The default 200 shuffle partitions would run 200 tasks per groupBy over a handful of
    # rows; 1 keeps each test fast
    session.conf.set("spark.sql.shuffle.partitions", "1")
    # The session time zone is UTC like every job's (build_spark), so date/time functions
    # give the same result on any machine

    yield session
    session.stop()
