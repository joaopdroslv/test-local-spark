"""A local SparkSession for the ERP's tests (one per test run, like the pipeline's)."""

from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:

    session = (
        SparkSession.builder.master("local[1]")  # one core: deterministic task order
        .appName("simulated-erp-tests")
        .config("spark.sql.shuffle.partitions", "1")  # tiny data: 1 task per shuffle
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
