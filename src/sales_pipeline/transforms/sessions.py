"""Visits: each user's events of a session, cut where 30 minutes pass without one
(`with_visits`, also used by the purchases), and the silver sessions table (`to_sessions`).

The source's `user_session` is not a visit: most last about a minute, but some ids come back
days later (in October, 17,086 of them span over 24 hours, up to 30 days, with gaps of up to
29 days between two events). So a session is cut into **visits** where 30 minutes pass without
an event, the usual web analytics rule (October: 9.24M `user_session`s -> 9.44M visits, the
longest 7.5 hours). Each user's events are cut separately: a few `user_session`s (348 in
October) have more than one user.

A visit is identified by its user, its `user_session` and its first event's time, not by its
number within the session: that number would change with how much of the session a run
reads, while the first event of a visit is the same whichever older visits are read.
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# A visit ends after this long without an event
VISIT_TIMEOUT = "INTERVAL 30 MINUTES"


def with_visits(events: DataFrame) -> DataFrame:
    """The silver `events`, each with its visit: `session_id` and `session_start` (both null
    for an event without a `user_session`, which belongs to no visit).

    Window functions, over each user's events of a session in time order: `lag` gives the
    previous event's time, an event more than 30 minutes after it (or the first one) starts
    a visit, and a running `sum` of those starts numbers the visits; the visit's first event
    time then gives its id. Every table about visits (sessions, purchases) tags its events
    here, so they all get the same `session_id`.
    """

    session = Window.partitionBy("user_session", "user_hash").orderBy("event_time", "event_id")
    previous = F.lag("event_time").over(session)
    starts_visit = previous.isNull() | (previous < F.col("event_time") - F.expr(VISIT_TIMEOUT))
    numbered = events.withColumn(
        "_visit",
        F.sum(starts_visit.cast("int")).over(
            session.rowsBetween(Window.unboundedPreceding, Window.currentRow)
        ),
    )
    start = F.min("event_time").over(Window.partitionBy("user_session", "user_hash", "_visit"))
    # The natural key in one column (like dbt's surrogate keys): what gold joins on
    key = F.concat_ws("|", "user_hash", "user_session", F.unix_micros(start).cast("string"))
    in_session = F.col("user_session").isNotNull()
    return numbered.select(
        *events.columns,
        F.when(in_session, F.sha2(key, 256)).alias("session_id"),
        F.when(in_session, start).alias("session_start"),
    )


def to_sessions(events: DataFrame) -> DataFrame:
    """One row per visit of the silver `events` (with_visits), partitioned by the day it
    started. Events without a `user_session` (33 in the whole source) are left out."""

    def count_of(event_type: str):

        return F.count_if(F.col("event_type") == event_type)

    visits = (
        with_visits(events)
        .filter(F.col("session_id").isNotNull())
        .groupBy("session_id", "user_hash", "user_session", "session_start")
        .agg(
            F.max("event_time").alias("session_end"),
            F.count("*").alias("events"),
            count_of("view").alias("views"),
            count_of("cart").alias("carts"),
            count_of("remove_from_cart").alias("removals"),
            count_of("purchase").alias("purchases"),
            # A visit without purchases made 0, not an unknown amount. The 0 goes after the
            # sum: inside the `when` it would widen the type (decimal(22,2) instead of (20,2))
            F.coalesce(
                F.sum(F.when(F.col("event_type") == "purchase", F.col("price"))), F.lit(0)
            ).alias("revenue"),
        )
    )
    return visits.select(
        "session_id",
        "user_hash",
        "user_session",
        "session_start",
        "session_end",
        F.timestamp_diff("SECOND", "session_start", "session_end").alias("duration_seconds"),
        "events",
        "views",
        "carts",
        "removals",
        "purchases",
        "revenue",
        (F.col("purchases") > 0).alias("converted"),
        F.to_date("session_start").alias("session_date"),
    )
