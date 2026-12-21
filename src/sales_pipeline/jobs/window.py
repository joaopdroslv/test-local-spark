"""The days a job run rebuilds: the last N, today (UTC) included.

The jobs that rebuild a window of recent days (`--days`) get its first day here, so what
"the last N days" means is written once.
"""

from datetime import UTC, date, datetime, timedelta


def first_day(days: int) -> date:
    """The first of the last `days` days, today included: 1 is today, 2 yesterday.

    In UTC, like the tables' days (the session time zone is UTC: build_spark).
    """

    return datetime.now(UTC).date() - timedelta(days=days - 1)
