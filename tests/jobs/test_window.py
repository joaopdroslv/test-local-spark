"""The days a job run rebuilds (pure Python)."""

from datetime import UTC, datetime, timedelta

from sales_pipeline.jobs import window


def test_first_day_counts_today_in_utc():

    today = datetime.now(UTC).date()

    assert window.first_day(1) == today
    assert window.first_day(2) == today - timedelta(days=1)
