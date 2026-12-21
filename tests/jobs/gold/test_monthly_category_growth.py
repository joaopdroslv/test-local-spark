"""The monthly growth job's read of the gold daily sales, on a local table."""

from datetime import date
from decimal import Decimal

from sales_pipeline.jobs.gold.monthly_category_growth import read_daily_sales

DAILY_SALES_DDL = (
    "sale_date date, category_id bigint, category_code string, category_l1 string, "
    "brand string, purchases bigint, revenue decimal(20,2)"
)


def test_read_daily_sales_reads_every_day(spark, tmp_path):

    source = str(tmp_path / "daily_sales")
    days = [date(2026, 10, 1), date(2026, 11, 30), date(2026, 12, 18)]
    spark.createDataFrame(
        [(day, 10, "a", "a", "b", 1, Decimal("1.00")) for day in days], DAILY_SALES_DDL
    ).write.partitionBy("sale_date").parquet(source)

    daily = read_daily_sales(spark=spark, source=source)

    assert sorted(row.sale_date for row in daily.collect()) == days


def test_read_daily_sales_without_a_table_is_none(spark, tmp_path):

    assert read_daily_sales(spark=spark, source=str(tmp_path / "daily_sales")) is None


def test_read_daily_sales_of_a_table_without_data_files_is_none(spark, tmp_path):

    source = str(tmp_path / "daily_sales")
    spark.createDataFrame([], DAILY_SALES_DDL).write.partitionBy("sale_date").parquet(source)

    assert read_daily_sales(spark=spark, source=source) is None
