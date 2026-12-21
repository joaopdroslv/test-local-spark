"""Silver purchases from silver events: the columns, the visit, what happened before in it."""

import hashlib
from datetime import datetime, timedelta
from decimal import Decimal

import pytest
from chispa import assert_df_equality

from sales_pipeline.transforms.purchases import to_purchases
from sales_pipeline.transforms.sessions import to_sessions

EVENTS_DDL = (
    "event_id string, event_time timestamp, event_type string, product_id bigint, "
    "category_id bigint, category_code string, category_l1 string, category_l2 string, "
    "category_l3 string, category_l4 string, brand string, price decimal(10,2), "
    "user_hash string, user_session string, sent_at timestamp, "
    "_source_file string, event_date date"
)
EVENTS_COLUMNS = [field.split()[0] for field in EVENTS_DDL.split(", ")]
PURCHASES_DDL = (
    "event_id string, event_time timestamp, product_id bigint, category_id bigint, "
    "category_code string, category_l1 string, category_l2 string, category_l3 string, "
    "category_l4 string, brand string, price decimal(10,2), user_hash string, "
    "user_session string, session_id string, seconds_into_session bigint, "
    "viewed_before boolean, carted_before boolean, event_date date"
)
PURCHASES_COLUMNS = [field.split()[0] for field in PURCHASES_DDL.split(", ")]

USER = "a1" * 32  # a user_hash
SESSION = "8187d148-3c41-46d4-b0c0-9c08cd9dc564"
PRODUCT = 1004856
T0 = datetime(2026, 12, 10, 14, 0, 0, 250000)  # session time zone: UTC

# A silver event: a view of PRODUCT by USER in SESSION at T0
DEFAULT_EVENT = {
    "event_id": "2019-Oct:17",
    "event_time": T0,
    "event_type": "view",
    "product_id": PRODUCT,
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


def at(minutes):

    return T0 + timedelta(minutes=minutes)


def session_id(start):
    """The id of USER's visit of SESSION started at `start` (as transforms/sessions.py)."""

    micros = (start - datetime(1970, 1, 1)) // timedelta(microseconds=1)
    return hashlib.sha256(f"{USER}|{SESSION}|{micros}".encode()).hexdigest()


def context(purchases):
    """(seconds_into_session, viewed_before, carted_before) of each purchase, by time."""

    return [
        (row.seconds_into_session, row.viewed_before, row.carted_before)
        for row in purchases.orderBy("event_time").collect()
    ]


def test_a_purchase_gets_its_visit_and_what_led_to_it(spark, make_events):

    events = make_events(
        {"event_time": at(0)},
        {"event_time": at(1), "event_type": "cart"},
        {"event_time": at(3), "event_type": "purchase"},
    )

    purchase = DEFAULT_EVENT | {
        "event_id": "2019-Oct:2",
        "event_time": at(3),
        "session_id": session_id(at(0)),
        "seconds_into_session": 180,
        "viewed_before": True,
        "carted_before": True,
    }
    assert_df_equality(
        to_purchases(events),
        spark.createDataFrame([tuple(purchase[name] for name in PURCHASES_COLUMNS)], PURCHASES_DDL),
        ignore_nullable=True,
    )


def test_the_session_id_is_the_one_of_the_sessions_table(make_events):

    events = make_events(
        {"event_time": at(0)},
        {"event_time": at(50), "event_type": "purchase"},  # a second visit
    )

    assert [row.session_id for row in to_purchases(events).collect()] == [
        row.session_id for row in to_sessions(events).filter("purchases > 0").collect()
    ]


@pytest.mark.parametrize(
    "before, expected",
    [
        pytest.param(
            [
                {"event_time": at(0), "product_id": 2},
                {"event_time": at(1), "product_id": 2, "event_type": "cart"},
            ],
            (120, False, False),
            id="another product",
        ),
        pytest.param(
            [{"event_time": at(-40)}, {"event_time": at(-39), "event_type": "cart"}],
            (0, False, False),
            id="an earlier visit",
        ),
        pytest.param(
            [
                {"event_time": at(1), "user_hash": "b2" * 32},
                {"event_time": at(1), "user_session": "0d4e6b2a-0000-4000-8000-000000000000"},
            ],
            (0, False, False),
            id="another user or session",
        ),
        pytest.param(
            [{"event_time": at(3)}, {"event_time": at(4), "event_type": "cart"}],
            (0, False, False),
            id="after the purchase",
        ),
        pytest.param(
            [{"event_time": at(1), "event_type": "cart"}],
            (60, False, True),
            id="carted without a view",
        ),
    ],
)
def test_only_the_same_product_earlier_in_the_visit_counts(make_events, before, expected):

    events = make_events(*before, {"event_time": at(2), "event_type": "purchase"})

    assert context(to_purchases(events)) == [expected]


def test_only_purchases_are_kept(make_events):

    events = make_events(
        {"event_time": at(0)},
        {"event_time": at(1), "event_type": "cart"},
        {"event_time": at(2), "event_type": "remove_from_cart"},
    )

    assert to_purchases(events).count() == 0


def test_a_purchase_without_a_session_is_kept_without_a_visit(make_events):

    events = make_events(
        {"event_time": at(0), "user_session": None},
        {"event_time": at(1), "event_type": "purchase", "user_session": None},
    )

    [row] = to_purchases(events).collect()
    assert (row.session_id, row.seconds_into_session) == (None, None)
    assert (row.viewed_before, row.carted_before) == (None, None)
