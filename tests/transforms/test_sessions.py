"""Silver sessions from silver events: where visits are cut, what a visit counts, its id."""

import hashlib
from datetime import datetime, timedelta
from decimal import Decimal

import pytest
from chispa import assert_df_equality

from sales_pipeline.transforms.sessions import to_sessions

EVENTS_DDL = (
    "event_id string, event_time timestamp, event_type string, product_id bigint, "
    "category_id bigint, category_code string, category_l1 string, category_l2 string, "
    "category_l3 string, category_l4 string, brand string, price decimal(10,2), "
    "user_hash string, user_session string, sent_at timestamp, "
    "_source_file string, event_date date"
)
EVENTS_COLUMNS = [field.split()[0] for field in EVENTS_DDL.split(", ")]
SESSIONS_DDL = (
    "session_id string, user_hash string, user_session string, session_start timestamp, "
    "session_end timestamp, duration_seconds bigint, events bigint, views bigint, "
    "carts bigint, removals bigint, purchases bigint, revenue decimal(20,2), "
    "converted boolean, session_date date"
)
SESSIONS_COLUMNS = [field.split()[0] for field in SESSIONS_DDL.split(", ")]

USER = "a1" * 32  # a user_hash
SESSION = "8187d148-3c41-46d4-b0c0-9c08cd9dc564"
T0 = datetime(2026, 12, 10, 14, 0, 0, 250000)  # session time zone: UTC

# A silver event: a view by USER in SESSION at T0
DEFAULT_EVENT = {
    "event_id": "2019-Oct:17",
    "event_time": T0,
    "event_type": "view",
    "product_id": 1004856,
    "category_id": 10,
    "category_code": "electronics.smartphone",
    "category_l1": "electronics",
    "category_l2": "smartphone",
    "category_l3": None,
    "category_l4": None,
    "brand": "samsung",
    "price": Decimal("130.76"),
    "user_hash": USER,
    "user_session": SESSION,
    "sent_at": T0 + timedelta(minutes=1),
    "_source_file": "s3a://landing/events/date=2026-12-10/hour=14/batch.jsonl.gz",
    "event_date": T0.date(),
}


@pytest.fixture
def make_events(spark):
    """Silver events from partial dicts over DEFAULT_EVENT, each with its own event_id."""

    def make(*overrides):

        rows = [
            tuple(
                (DEFAULT_EVENT | {"event_id": f"2019-Oct:{n}"} | override)[name]
                for name in EVENTS_COLUMNS
            )
            for n, override in enumerate(overrides)
        ]
        return spark.createDataFrame(rows, EVENTS_DDL)

    return make


def session_id(user_hash, user_session, start):
    """The id a visit should get: sha256 of its user, session and start (microseconds)."""

    micros = (start - datetime(1970, 1, 1)) // timedelta(microseconds=1)
    return hashlib.sha256(f"{user_hash}|{user_session}|{micros}".encode()).hexdigest()


def visit(start, end, **counts):
    """An expected visit of USER in SESSION (override user / session through counts)."""

    row = {
        "user_hash": USER,
        "user_session": SESSION,
        "session_start": start,
        "session_end": end,
        "duration_seconds": int((end - start).total_seconds()),
        "events": 1,
        "views": 1,
        "carts": 0,
        "removals": 0,
        "purchases": 0,
        "revenue": Decimal("0.00"),
        "converted": False,
        "session_date": start.date(),
    } | counts
    row["session_id"] = session_id(
        user_hash=row["user_hash"], user_session=row["user_session"], start=start
    )
    return row


def assert_sessions(spark, actual, *expected):

    rows = [tuple(row[name] for name in SESSIONS_COLUMNS) for row in expected]
    assert_df_equality(
        actual,
        spark.createDataFrame(rows, SESSIONS_DDL),
        ignore_nullable=True,
        ignore_row_order=True,
    )


def at(minutes):

    return T0 + timedelta(minutes=minutes)


def test_a_visit_counts_its_events_by_type(spark, make_events):

    events = make_events(
        {"event_time": at(0)},
        {"event_time": at(1), "event_type": "cart"},
        {"event_time": at(2), "event_type": "remove_from_cart"},
        {"event_time": at(3), "event_type": "cart"},
        {"event_time": at(4), "event_type": "purchase"},
        {"event_time": at(5), "event_type": "purchase", "price": Decimal("10.01")},
    )

    assert_sessions(
        spark,
        to_sessions(events),
        visit(
            start=at(0),
            end=at(5),
            events=6,
            views=1,
            carts=2,
            removals=1,
            purchases=2,
            revenue=Decimal("140.77"),
            converted=True,
        ),
    )


def test_a_visit_without_purchases_made_zero(spark, make_events):

    events = make_events({"event_time": at(0)}, {"event_time": at(2), "event_type": "cart"})

    assert_sessions(spark, to_sessions(events), visit(start=at(0), end=at(2), events=2, carts=1))


def test_thirty_minutes_without_an_event_do_not_end_a_visit(spark, make_events):

    events = make_events({"event_time": at(0)}, {"event_time": at(30)})

    assert_sessions(spark, to_sessions(events), visit(start=at(0), end=at(30), events=2, views=2))


def test_more_than_thirty_minutes_without_an_event_start_a_new_visit(spark, make_events):

    # Counted from the previous event, not from the start of the visit
    later = at(29 + 30) + timedelta(milliseconds=1)
    events = make_events(
        {"event_time": at(0)},
        {"event_time": at(29)},
        {"event_time": later},
        # Days later, the same session id: one more visit, not a visit of days
        {"event_time": at(3 * 24 * 60)},
    )

    assert_sessions(
        spark,
        to_sessions(events),
        visit(start=at(0), end=at(29), events=2, views=2),
        visit(start=later, end=later),
        visit(start=at(3 * 24 * 60), end=at(3 * 24 * 60)),
    )


def test_each_user_and_each_session_has_its_own_visits(spark, make_events):

    other_user = "b2" * 32
    other_session = "0d4e6b2a-0000-4000-8000-000000000000"
    # Another user's event and another session's, in a 40-minute gap of the first visit: they
    # don't keep it going
    events = make_events(
        {"event_time": at(0)},
        {"event_time": at(20), "user_hash": other_user},
        {"event_time": at(25), "user_session": other_session},
        {"event_time": at(40)},
    )

    assert_sessions(
        spark,
        to_sessions(events),
        visit(start=at(0), end=at(0)),
        visit(start=at(40), end=at(40)),
        visit(start=at(20), end=at(20), user_hash=other_user),
        visit(start=at(25), end=at(25), user_session=other_session),
    )


def test_events_without_a_session_belong_to_no_visit(spark, make_events):

    events = make_events({"event_time": at(0)}, {"event_time": at(1), "user_session": None})

    assert_sessions(spark, to_sessions(events), visit(start=at(0), end=at(0)))


def test_a_visit_belongs_to_the_day_it_started(spark, make_events):

    before_midnight = datetime(2026, 12, 10, 23, 50)
    after_midnight = datetime(2026, 12, 11, 0, 10)
    events = make_events(
        {"event_time": before_midnight, "event_date": before_midnight.date()},
        {"event_time": after_midnight, "event_date": after_midnight.date()},
    )

    assert_sessions(
        spark,
        to_sessions(events),
        visit(start=before_midnight, end=after_midnight, events=2, views=2),
    )


def test_a_visit_gets_the_same_id_without_the_earlier_visits_of_its_session(spark, make_events):

    # A run that reads only recent days may miss a session's first visits
    first = {"event_time": at(0)}
    second = [{"event_time": at(60)}, {"event_time": at(61), "event_type": "cart"}]

    whole = to_sessions(make_events(first, *second))
    partial = to_sessions(make_events(*second))

    assert_df_equality(whole.filter(whole.session_start == at(60)), partial, ignore_nullable=True)
