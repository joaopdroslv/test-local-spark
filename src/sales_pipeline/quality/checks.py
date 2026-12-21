"""Data quality checks: the data contract's rules on each bronze event row, and the unique
keys of the tables written.

Row rules (docs/data-contract.md): `with_failures` adds `_failures` to bronze rows, the
names of the rules a row breaks, empty when it breaks none. Silver keeps only the rows with
none (`to_silver_events`); the others go to the quarantine (`to_quarantine`), whole and with
their reasons, for someone to look at; the job logs how many rows each rule left out
(`failure_counts`).

The rules:
- `corrupt`: the line isn't a JSON object, or a value doesn't fit its type (bronze's
  `_is_corrupt`). A corrupt row gets this reason alone: its null fields weren't missing,
  they were unreadable, and the raw line says why;
- `missing_<field>`: a field the contract doesn't allow to be null is null (the fields with
  `nullable=False` in LANDING_EVENT_SCHEMA, the contract's table in code);
- `unknown_event_type`: not one of the contract's four event types;
- `negative_price`: a price below 0;
- `malformed_price`: the price in the raw line isn't a JSON number with at most 2 decimals.
  Checked on the text because parsing coerces silently (`"12,50"` -> 1250.00, `12.505` ->
  12.51: TODO 6.1);
- `event_time_after_sent_at`: an event sent before it happened. The contract's only bound on
  `event_time`: a late event (`sent_at` well after it) is valid.
A rule never fires on a null: a missing value is `missing_<field>`'s business alone.

Table checks: `check_unique` raises when a key that must be unique (`event_id` in silver
events and purchases, `session_id` in sessions) is in more than one row. A job runs it on
the days it has just written, read back: a duplicate there means the table is wrong (a bug,
not a bad input row), so the job fails and someone must look; the next good run rewrites
those days. Only those days: an event in a day written by another run is not compared (a
re-sent event that changed day; upserts by key are TODO 7.3).
"""

import logging

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from sales_pipeline.schemas import LANDING_EVENT_SCHEMA

logger = logging.getLogger(__name__)

EVENT_TYPES = ["view", "cart", "remove_from_cart", "purchase"]
REQUIRED_FIELDS = [field.name for field in LANDING_EVENT_SCHEMA.fields if not field.nullable]

# The price's token in the raw line, up to the next comma, brace or space: a number (`130.76`),
# but also whatever else the producer might have sent (`"12,50"` gives `"12`, still not one)
_RAW_PRICE = r'"price"\s*:\s*([^,}\s]+)'
# A JSON number with at most 2 decimals; the sign is negative_price's business
_TWO_DECIMALS = r"^-?[0-9]+(\.[0-9]{1,2})?$"


def event_rules() -> list[tuple[str, Column]]:
    """(name, condition true when a row breaks the rule), in the order `_failures` lists them.

    A function, not a constant: building a Column needs a running Spark session.
    """

    raw_price = F.regexp_extract("_raw", _RAW_PRICE, 1)
    return [
        *[(f"missing_{name}", F.col(name).isNull()) for name in REQUIRED_FIELDS],
        ("unknown_event_type", ~F.col("event_type").isin(EVENT_TYPES)),
        ("negative_price", F.col("price") < 0),
        # No token (no price key) or `null`: the parsed price is null, missing_price says so
        ("malformed_price", ~raw_price.isin("", "null") & ~raw_price.rlike(_TWO_DECIMALS)),
        ("event_time_after_sent_at", F.col("event_time") > F.col("sent_at")),
    ]


def failures() -> Column:
    """The names of the rules a bronze event row breaks (an array; empty: the row is valid)."""

    # when() without otherwise() is null when its condition is false or null; array_compact
    # drops the nulls
    broken = F.array_compact(F.array(*[F.when(rule, name) for name, rule in event_rules()]))
    return F.when(F.col("_is_corrupt"), F.array(F.lit("corrupt"))).otherwise(broken)


def is_valid() -> Column:
    """True when a bronze event row breaks no rule: the rows silver keeps."""

    return F.size(failures()) == 0


def with_failures(bronze: DataFrame) -> DataFrame:
    """Bronze event rows + `_failures` (array of rule names; empty: the row is valid)."""

    return bronze.withColumn("_failures", failures())


def to_quarantine(bronze: DataFrame) -> DataFrame:
    """The bronze event rows that break a rule: every bronze column (the raw line, where it
    came from) + `_failures`. Exactly the rows silver leaves out before deduplicating."""

    return with_failures(bronze).filter(F.size("_failures") > 0)


def failure_counts(checked: DataFrame) -> DataFrame:
    """How many rows break each rule (`rule`, `rows`), by rule name; a row counts once per
    rule it breaks. `checked`: rows from `with_failures`."""

    return (
        checked.select(F.explode("_failures").alias("rule"))
        .groupBy("rule")
        .agg(F.count("*").alias("rows"))
        .orderBy("rule")
    )


class DuplicateKeyError(Exception):
    """A table has a key that must be unique in more than one row."""


def duplicate_keys(table: DataFrame, key: list[str]) -> DataFrame:
    """The values of `key` found in more than one row of `table`: the key's columns + `rows`,
    by key. A null is a value like any other (two rows with a null key share it), as in
    groupBy."""

    return (
        table.groupBy(*key).agg(F.count("*").alias("rows")).filter(F.col("rows") > 1).orderBy(*key)
    )


def check_unique(table: DataFrame, key: list[str], name: str) -> None:
    """Raise DuplicateKeyError if a value of `key` is in more than one row of `table`; log
    the check otherwise.

    `name` says which table, in the messages; the error shows the first duplicates.
    """

    duplicates = duplicate_keys(table=table, key=key)
    first = duplicates.limit(5).collect()  # a few rows
    if first:
        examples = ", ".join(str(row.asDict()) for row in first)
        raise DuplicateKeyError(
            f"{name}: {duplicates.count()} values of {key} in more than one row, e.g. {examples}"
        )
    logger.info("Checked %s: one row per %s", name, ", ".join(key))
