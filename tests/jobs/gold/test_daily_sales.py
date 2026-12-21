"""The daily sales job's window, on a local silver purchases table: which days a run rebuilds,
and a table with no purchases yet."""

from datetime import date, datetime
from decimal import Decimal

from sales_pipeline.jobs.gold.daily_sales import sales_since

PURCHASES_DDL = (
    "event_id string, event_time timestamp, product_id bigint, category_id bigint, "
    "category_code string, category_l1 string, category_l2 string, category_l3 string, "
    "category_l4 string, brand string, price decimal(10,2), user_hash string, "
    "user_session string, session_id string, seconds_into_session bigint, "
    "viewed_before boolean, carted_before boolean, event_date date"
)
PURCHASES_COLUMNS = [field.split()[0] for field in PURCHASES_DDL.split(", ")]


def purchase(event_id: str, day: date) -> tuple:

    fields = {"event_id": event_id, "event_time": datetime(day.year, day.month, day.day, 12)}
    fields |= {"category_id": 10, "price": Decimal("1.00"), "event_date": day}
    return tuple(fields.get(name) for name in PURCHASES_COLUMNS)  # the others null


def test_sales_since_rebuilds_only_the_days_of_the_window(spark, tmp_path):

    source = str(tmp_path / "purchases")
    days = [date(2026, 12, 8), date(2026, 12, 9), date(2026, 12, 9), date(2026, 12, 10)]
    spark.createDataFrame(
        [purchase(event_id=str(n), day=day) for n, day in enumerate(days)], PURCHASES_DDL
    ).write.partitionBy("event_date").parquet(source)

    sales = sales_since(spark=spark, source=source, first_day=date(2026, 12, 9))

    assert sorted((row.sale_date, row.purchases) for row in sales.collect()) == [
        (date(2026, 12, 9), 2),
        (date(2026, 12, 10), 1),
    ]


def test_sales_since_without_purchases_is_none(spark, tmp_path):

    assert (
        sales_since(spark=spark, source=str(tmp_path / "purchases"), first_day=date(2026, 12, 9))
        is None
    )


def test_sales_since_a_table_written_before_the_first_purchase_is_none(spark, tmp_path):

    # What the purchases job leaves before any purchase: no data files, only _SUCCESS
    source = str(tmp_path / "purchases")
    spark.createDataFrame([], PURCHASES_DDL).write.partitionBy("event_date").parquet(source)

    assert sales_since(spark=spark, source=source, first_day=date(2026, 12, 9)) is None
