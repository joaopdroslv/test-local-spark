"""The data contract's rules on bronze event rows (which rules a row breaks, the counts), and
the unique keys of a table."""

import logging
from datetime import datetime
from decimal import Decimal

import pytest
from chispa import assert_df_equality

from sales_pipeline.quality.checks import (
    REQUIRED_FIELDS,
    DuplicateKeyError,
    check_unique,
    duplicate_keys,
    failure_counts,
    to_quarantine,
    with_failures,
)

ROW_DDL = (
    "event_id string, event_time timestamp, event_type string, product_id bigint, "
    "category_id bigint, category_code string, brand string, price decimal(10,2), "
    "user_id bigint, user_session string, sent_at timestamp, _raw string, _is_corrupt boolean"
)
COLUMNS = [field.split()[0] for field in ROW_DDL.split(", ")]


def raw_line(price="130.76"):
    """The contract's example line, with `price` as the producer wrote it (a JSON token)."""

    return (
        '{"event_id": "2019-Oct:17", "event_time": "2026-12-10T15:39:51.250Z", '
        '"event_type": "view", "product_id": 1004856, "category_id": 2053013555631882655, '
        '"category_code": "electronics.smartphone", "brand": "samsung", '
        f'"price": {price}, "user_id": 543272936, '
        '"user_session": "8187d148-3c41-46d4-b0c0-9c08cd9dc564", '
        '"sent_at": "2026-12-10T15:40:00.000Z"}'
    )


# A valid bronze row: the parsed fields of raw_line()
DEFAULT_ROW = {
    "event_id": "2019-Oct:17",
    "event_time": datetime(2026, 12, 10, 15, 39, 51, 250000),
    "event_type": "view",
    "product_id": 1004856,
    "category_id": 2053013555631882655,
    "category_code": "electronics.smartphone",
    "brand": "samsung",
    "price": Decimal("130.76"),
    "user_id": 543272936,
    "user_session": "8187d148-3c41-46d4-b0c0-9c08cd9dc564",
    "sent_at": datetime(2026, 12, 10, 15, 40),
    "_raw": raw_line(),
    "_is_corrupt": False,
}


@pytest.fixture
def failures_of(spark):
    """The `_failures` of each row built from partial dicts over DEFAULT_ROW, in order."""

    def failures(*overrides):

        rows = [tuple((DEFAULT_ROW | override)[name] for name in COLUMNS) for override in overrides]
        checked = with_failures(spark.createDataFrame(rows, ROW_DDL))
        return [row["_failures"] for row in checked.collect()]  # a few rows

    return failures


def test_a_valid_row_breaks_no_rule(failures_of):

    assert failures_of({}) == [[]]


def test_the_checks_only_add_the_failures(spark):

    bronze = spark.createDataFrame([tuple(DEFAULT_ROW[name] for name in COLUMNS)], ROW_DDL)

    checked = with_failures(bronze)

    assert checked.columns == [*COLUMNS, "_failures"]
    assert_df_equality(checked.drop("_failures"), bronze)


def test_a_corrupt_row_gets_that_reason_alone(failures_of):

    # A value of the wrong type: nulled by the parse, the row flagged; not "missing"
    unreadable = {"product_id": None, "_raw": '{"product_id": "abc"}', "_is_corrupt": True}
    # Not JSON at all: every field null
    broken = {name: None for name in COLUMNS} | {"_raw": "{not json", "_is_corrupt": True}

    assert failures_of(unreadable, broken) == [["corrupt"], ["corrupt"]]


def test_the_required_fields_are_the_non_nullable_ones_of_the_contract():

    assert REQUIRED_FIELDS == [
        "event_id",
        "event_time",
        "event_type",
        "product_id",
        "category_id",
        "price",
        "user_id",
        "sent_at",
    ]


@pytest.mark.parametrize("field", REQUIRED_FIELDS)
def test_a_missing_required_field(failures_of, field):

    # A null price is in the raw line too: a null token is not a malformed price
    raw = raw_line("null") if field == "price" else raw_line()

    assert failures_of({field: None, "_raw": raw}) == [[f"missing_{field}"]]


def test_optional_fields_may_be_missing(failures_of):

    assert failures_of({"category_code": None, "brand": None, "user_session": None}) == [[]]


@pytest.mark.parametrize("event_type", ["view", "cart", "remove_from_cart", "purchase"])
def test_the_contract_event_types_are_valid(failures_of, event_type):

    assert failures_of({"event_type": event_type}) == [[]]


@pytest.mark.parametrize("event_type", ["click", "VIEW", "purchase ", ""])
def test_any_other_event_type_is_unknown(failures_of, event_type):

    assert failures_of({"event_type": event_type}) == [["unknown_event_type"]]


def test_a_zero_price_is_valid_and_a_negative_one_is_not(failures_of):

    zero = {"price": Decimal("0.00"), "_raw": raw_line("0.0")}
    negative = {"price": Decimal("-1.50"), "_raw": raw_line("-1.5")}

    assert failures_of(zero, negative) == [[], ["negative_price"]]


@pytest.mark.parametrize("token", ["130.76", "130.7", "130", "0", "2574.07"])
def test_a_json_number_with_at_most_two_decimals_is_a_well_formed_price(failures_of, token):

    assert failures_of({"_raw": raw_line(token)}) == [[]]


@pytest.mark.parametrize(
    "token",
    [
        '"12,50"',  # a string, comma decimal: parsed as 1250.00 without a flag
        "12.505",  # 3 decimals: parsed as 12.51
        '"130.76"',  # a number, but sent as a string
        "1.3076e2",  # exponent notation
    ],
)
def test_a_price_that_is_not_a_two_decimal_json_number_is_malformed(failures_of, token):

    # The parsed price looks fine: only the raw line tells
    assert failures_of({"_raw": raw_line(token)}) == [["malformed_price"]]


def test_an_event_sent_before_it_happened(failures_of):

    at_send = {"event_time": DEFAULT_ROW["sent_at"]}
    after_send = {"event_time": datetime(2026, 12, 10, 15, 40, 0, 1000)}
    # Late (a day before it was sent) is valid: the contract has no lower bound
    late = {"event_time": datetime(2026, 12, 9, 15, 40)}

    assert failures_of(at_send, after_send, late) == [[], ["event_time_after_sent_at"], []]


def test_every_rule_a_row_breaks_is_listed(failures_of):

    row = {
        "event_id": None,
        "event_type": "click",
        "price": Decimal("-1.01"),
        "_raw": raw_line("-1.005"),
    }

    assert failures_of(row) == [
        ["missing_event_id", "unknown_event_type", "negative_price", "malformed_price"]
    ]


def test_the_quarantine_has_the_rows_that_break_a_rule_whole_with_their_reasons(spark):

    rows = [
        {},
        {"event_id": "2019-Oct:18", "event_type": "click"},
        {"event_id": "2019-Oct:19", "_raw": "{not json", "_is_corrupt": True},
        {"event_id": "2019-Oct:20", "price": Decimal("0.00"), "_raw": raw_line("0")},
    ]
    bronze = spark.createDataFrame(
        [tuple((DEFAULT_ROW | row)[name] for name in COLUMNS) for row in rows], ROW_DDL
    )

    quarantine = to_quarantine(bronze)

    expected = spark.createDataFrame(
        [
            tuple((DEFAULT_ROW | row)[name] for name in COLUMNS) + (failures,)
            for row, failures in [
                (rows[1], ["unknown_event_type"]),
                (rows[2], ["corrupt"]),
            ]
        ],
        f"{ROW_DDL}, _failures array<string>",
    )
    assert_df_equality(quarantine, expected, ignore_nullable=True, ignore_row_order=True)


def test_failure_counts_by_rule(spark):

    rows = [
        {},
        {"event_type": "click"},
        {"event_type": "click", "price": Decimal("-1.00")},
        {"_is_corrupt": True},
    ]
    bronze = spark.createDataFrame(
        [tuple((DEFAULT_ROW | row)[name] for name in COLUMNS) for row in rows], ROW_DDL
    )

    expected = spark.createDataFrame(
        [("corrupt", 1), ("negative_price", 1), ("unknown_event_type", 2)],
        "rule string, rows bigint",
    )
    assert_df_equality(failure_counts(with_failures(bronze)), expected, ignore_nullable=True)


def test_no_failures_no_counts(spark):

    bronze = spark.createDataFrame([tuple(DEFAULT_ROW[name] for name in COLUMNS)], ROW_DDL)

    assert failure_counts(with_failures(bronze)).count() == 0


# ---------------------------------------------------------------- unique keys

TABLE_DDL = "session_id string, user_hash string, events int"


def test_duplicate_keys_lists_each_shared_value_once_with_its_rows(spark):

    table = spark.createDataFrame(
        [
            ("b", "u1", 1),
            ("a", "u1", 2),
            ("b", "u2", 3),
            ("c", "u1", 4),
            ("b", "u3", 5),
            ("a", "u2", 6),
        ],
        TABLE_DDL,
    )

    expected = spark.createDataFrame([("a", 2), ("b", 3)], "session_id string, rows bigint")
    assert_df_equality(
        duplicate_keys(table=table, key=["session_id"]), expected, ignore_nullable=True
    )


def test_a_key_of_several_columns_is_shared_only_when_all_are_equal(spark):

    table = spark.createDataFrame(
        [("a", "u1", 1), ("a", "u2", 2), ("b", "u1", 3), ("b", "u1", 4)], TABLE_DDL
    )

    expected = spark.createDataFrame(
        [("b", "u1", 2)], "session_id string, user_hash string, rows bigint"
    )
    assert_df_equality(
        duplicate_keys(table=table, key=["session_id", "user_hash"]), expected, ignore_nullable=True
    )


def test_two_null_keys_are_a_duplicate(spark):

    table = spark.createDataFrame([(None, "u1", 1), (None, "u2", 2)], TABLE_DDL)

    assert [row.asDict() for row in duplicate_keys(table=table, key=["session_id"]).collect()] == [
        {"session_id": None, "rows": 2}
    ]


def test_check_unique_passes_on_unique_keys(spark):

    table = spark.createDataFrame([("a", "u1", 1), ("b", "u1", 2)], TABLE_DDL)

    check_unique(table=table, key=["session_id"], name="s3a://silver/sessions")  # no exception


def test_check_unique_logs_the_check(spark, caplog):

    table = spark.createDataFrame([("a", "u1", 1)], TABLE_DDL)

    with caplog.at_level(logging.INFO, logger="sales_pipeline.quality.checks"):
        check_unique(table=table, key=["session_id", "user_hash"], name="s3a://silver/sessions")

    assert caplog.messages == ["Checked s3a://silver/sessions: one row per session_id, user_hash"]


def test_check_unique_on_an_empty_table_passes(spark):

    check_unique(
        table=spark.createDataFrame([], TABLE_DDL), key=["session_id"], name="s3a://silver/sessions"
    )


def test_check_unique_says_which_table_how_many_values_and_shows_them(spark):

    table = spark.createDataFrame(
        [("a", "u1", 1), ("a", "u1", 2), ("b", "u1", 3), ("c", "u1", 4), ("c", "u2", 5)],
        TABLE_DDL,
    )

    with pytest.raises(DuplicateKeyError) as error:
        check_unique(table=table, key=["session_id"], name="s3a://silver/sessions")

    assert str(error.value) == (
        "s3a://silver/sessions: 2 values of ['session_id'] in more than one row, "
        "e.g. {'session_id': 'a', 'rows': 2}, {'session_id': 'c', 'rows': 2}"
    )


def test_check_unique_shows_only_the_first_five(spark):

    keys = [f"k{n}" for n in range(7)]
    table = spark.createDataFrame([(key, "u1", 1) for key in keys * 2], TABLE_DDL)

    with pytest.raises(DuplicateKeyError) as error:
        check_unique(table=table, key=["session_id"], name="t")

    message = str(error.value)
    assert message.startswith("t: 7 values of ['session_id'] in more than one row, e.g. ")
    assert message.count("'rows': 2") == 5
    assert "k4" in message and "k5" not in message
