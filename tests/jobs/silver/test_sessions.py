"""The sessions job's window, on a local silver events table: which visits a run rebuilds."""

from datetime import date, datetime

from sales_pipeline.jobs.silver.sessions import sessions_since

EVENTS_DDL = (
    "event_id string, event_time timestamp, event_type string, price decimal(10,2), "
    "user_hash string, user_session string, event_date date"
)


def test_sessions_since_rebuilds_only_the_visits_started_in_the_window(spark, tmp_path):

    source = str(tmp_path / "events")
    rows = [
        # (event_id, event_time, user_session), all views of one user
        # Started the day before the window and went on after midnight: read whole, so it is
        # known to start before the window, and left out
        ("1", datetime(2026, 12, 8, 23, 50), "crossing"),
        ("2", datetime(2026, 12, 9, 0, 10), "crossing"),
        ("3", datetime(2026, 12, 9, 0, 5), "first-day"),
        ("4", datetime(2026, 12, 10, 15, 0), "today"),
        # Under an older event day than it happened: impossible, but it shows that event days
        # before the day before the window are not read at all
        ("5", datetime(2026, 12, 9, 12, 0), "old"),
    ]
    old_day = {"5": date(2026, 12, 7)}
    spark.createDataFrame(
        [
            (n, time, "view", None, "u", session, old_day.get(n, time.date()))
            for n, time, session in rows
        ],
        EVENTS_DDL,
    ).write.partitionBy("event_date").parquet(source)

    sessions = sessions_since(spark=spark, source=source, first_day=date(2026, 12, 9))

    assert sorted(row.user_session for row in sessions.collect()) == ["first-day", "today"]


def test_sessions_since_without_events_is_none(spark, tmp_path):

    assert (
        sessions_since(spark=spark, source=str(tmp_path / "events"), first_day=date(2026, 12, 9))
        is None
    )


def test_sessions_since_a_table_written_without_events_is_none(spark, tmp_path):

    # What the events job leaves when its first run has no events: no data files, only _SUCCESS
    source = str(tmp_path / "events")
    spark.createDataFrame([], EVENTS_DDL).write.partitionBy("event_date").parquet(source)

    assert sessions_since(spark=spark, source=source, first_day=date(2026, 12, 9)) is None
