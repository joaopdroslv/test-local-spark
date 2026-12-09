"""Shared pytest fixtures.

Starting a SparkSession takes seconds (it boots a JVM), so the whole test run shares one
session (scope="session"). Tests must therefore never change global state on it.
"""

from collections.abc import Callable, Iterator
from datetime import datetime
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession

from sales_pipeline.config import Settings
from sales_pipeline.schemas import SALES_SCHEMA
from sales_pipeline.spark import build_spark

# A plausible completed order; tests override only the fields their case is about
DEFAULT_SALE: dict[str, Any] = {
    "order_ts": datetime(2025, 1, 15, 12, 0),
    "city": "New York",
    "state": "NY",
    "country": "United States",
    "product": "laptop",
    "category": "electronics",
    "channel": "online",
    "customer_id": 1,
    "quantity": 1,
    "unit_price": 100.0,
    "discount_pct": 0.0,
    "total_amount": 100.0,
    "payment_method": "credit_card",
    "status": "completed",
}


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
        spark_jars="",  # no s3a jars: faster startup, and unit tests never touch the lake
        # Unit tests never touch the lake; an unreachable endpoint makes any attempt fail fast
        lake_endpoint="http://lake.invalid:9000",
        lake_access_key="test",
        lake_secret_key="test",
    )
    session = build_spark("sales-pipeline-tests", settings)

    # The default 200 shuffle partitions would run 200 tasks per groupBy over a handful of
    # rows; 1 keeps each test fast
    session.conf.set("spark.sql.shuffle.partitions", "1")
    # Fixed time zone, so date/time functions (e.g. date_trunc to month) give the same
    # result on any machine
    session.conf.set("spark.sql.session.timeZone", "UTC")

    yield session
    session.stop()


@pytest.fixture
def make_sales(spark: SparkSession) -> Callable[..., DataFrame]:
    """Build a sales DataFrame (SALES_SCHEMA) from partial rows.

        sales = make_sales({"city": "London", "total_amount": 50.0}, {"status": "cancelled"})

    Every row starts from DEFAULT_SALE and gets a sequential order_id.
    """

    def _make(*overrides: dict[str, Any]) -> DataFrame:
        rows = [
            {**DEFAULT_SALE, "order_id": order_id, **override}
            for order_id, override in enumerate(overrides, start=1)
        ]
        return spark.createDataFrame(
            [tuple(row[field] for field in SALES_SCHEMA.fieldNames()) for row in rows],
            SALES_SCHEMA,
        )

    return _make
