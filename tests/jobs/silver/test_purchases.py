"""The purchases job's window, on a local silver events table: which purchases a run
rebuilds, and that they see the start of their visit."""

from datetime import date, datetime

from sales_pipeline.jobs.silver.purchases import purchases_since

EVENTS_DDL = (
    "event_id string, event_time timestamp, event_type string, product_id bigint, "
    "category_id bigint, category_code string, category_l1 string, category_l2 string, "
    "category_l3 string, category_l4 string, brand string, price decimal(10,2), "
    "user_hash string, user_session string, sent_at timestamp, "
    "_source_file string, event_date date"
)
EVENTS_COLUMNS = [field.split()[0] for field in EVENTS_DDL.split(", ")]


def test_purchases_since_rebuilds_the_window_with_whole_visits(spark, tmp_path):

    source = str(tmp_path / "events")
    rows = [
        # (event_id, event_time, event_type, user_session), all one user and one product
        # Put in the cart the day before the window, bought just after midnight: the cart
        # is read (the margin day), the purchase kept
        ("1", datetime(2026, 12, 8, 23, 50), "cart", "midnight"),
        ("2", datetime(2026, 12, 9, 0, 5), "purchase", "midnight"),
        # Bought the day before the window: left out
        ("3", datetime(2026, 12, 8, 12, 0), "purchase", "yesterday"),
        # Under an older event day than it happened: impossible, but it shows that event days
        # before the day before the window are not read at all (else it was carted before)
        ("4", datetime(2026, 12, 9, 0, 0), "cart", "old"),
        ("5", datetime(2026, 12, 9, 0, 1), "purchase", "old"),
    ]
    old_day = {"4": date(2026, 12, 7)}

    def event(n, time, kind, session):

        fields = {"event_id": n, "event_time": time, "event_type": kind, "product_id": 1}
        fields |= {"user_hash": "u", "user_session": session}
        fields["event_date"] = old_day.get(n, time.date())
        return tuple(fields.get(name) for name in EVENTS_COLUMNS)  # the others null

    spark.createDataFrame(
        [event(*row) for row in rows],
        EVENTS_DDL,
    ).write.partitionBy(
        "event_date"
    ).parquet(source)

    purchases = purchases_since(spark=spark, source=source, first_day=date(2026, 12, 9))

    assert sorted(
        (row.event_id, row.seconds_into_session, row.carted_before) for row in purchases.collect()
    ) == [("2", 900, True), ("5", 0, False)]


def test_purchases_since_without_events_is_none(spark, tmp_path):

    assert (
        purchases_since(spark=spark, source=str(tmp_path / "events"), first_day=date(2026, 12, 9))
        is None
    )


def test_purchases_since_a_table_written_without_events_is_none(spark, tmp_path):

    # What the events job leaves when its first run has no events: no data files, only _SUCCESS
    source = str(tmp_path / "events")
    spark.createDataFrame([], EVENTS_DDL).write.partitionBy("event_date").parquet(source)

    assert purchases_since(spark=spark, source=source, first_day=date(2026, 12, 9)) is None
