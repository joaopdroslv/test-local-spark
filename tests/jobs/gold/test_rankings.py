"""The ranking jobs' window, on a local silver purchases table: whole months, from the first
day of the month the window starts in."""

from datetime import date, datetime
from decimal import Decimal

import pytest

from sales_pipeline.jobs.gold import top_customers, top_products

PURCHASES_DDL = (
    "event_id string, event_time timestamp, product_id bigint, category_id bigint, "
    "category_code string, category_l1 string, category_l2 string, category_l3 string, "
    "category_l4 string, brand string, price decimal(10,2), user_hash string, "
    "user_session string, session_id string, seconds_into_session bigint, "
    "viewed_before boolean, carted_before boolean, event_date date"
)
PURCHASES_COLUMNS = [field.split()[0] for field in PURCHASES_DDL.split(", ")]
JOBS = [top_products, top_customers]


def purchase(event_id: str, day: date) -> tuple:

    fields = {"event_id": event_id, "event_time": datetime(day.year, day.month, day.day, 12)}
    fields |= {"product_id": 1, "price": Decimal("1.00"), "user_hash": "u", "event_date": day}
    return tuple(fields.get(name) for name in PURCHASES_COLUMNS)  # the others null


@pytest.mark.parametrize("job", JOBS, ids=lambda job: job.__name__.rsplit(".", 1)[-1])
def test_purchases_of_months_reads_whole_months(spark, tmp_path, job):

    source = str(tmp_path / "purchases")
    days = [date(2026, 11, 30), date(2026, 12, 1), date(2026, 12, 17), date(2026, 12, 18)]
    spark.createDataFrame(
        [purchase(event_id=str(n), day=day) for n, day in enumerate(days)], PURCHASES_DDL
    ).write.partitionBy("event_date").parquet(source)

    # A window starting on Dec 17 rebuilds December: every purchase of December, none before
    purchases = job.purchases_of_months(spark, source, first_day=date(2026, 12, 17))

    assert sorted(row.event_date for row in purchases.collect()) == days[1:]


@pytest.mark.parametrize("job", JOBS, ids=lambda job: job.__name__.rsplit(".", 1)[-1])
def test_purchases_of_months_without_purchases_is_none(spark, tmp_path, job):

    source = str(tmp_path / "purchases")
    assert job.purchases_of_months(spark, source, first_day=date(2026, 12, 9)) is None
    spark.createDataFrame([], PURCHASES_DDL).write.partitionBy("event_date").parquet(source)
    assert job.purchases_of_months(spark, source, first_day=date(2026, 12, 9)) is None
