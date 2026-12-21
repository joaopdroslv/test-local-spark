"""Profiling of the REES46 source events: what the data really looks like.

Input: the raw events, every column as text (REES46_CSV_SCHEMA), plus two columns the job
adds at read time:
- `file`: the source file of each row;
- `row_id`: the row's position in its file (increasing in file order).

`parse_events()` gives the typed view the other functions use. Everything is a pure
DataFrame -> DataFrame function; the tool's __main__.py reads and shows.

Spark 4 runs in ANSI mode by default: an invalid cast raises an error instead of returning
null. Profiling must survive bad values, so it uses the try_* variants (try_cast,
try_to_timestamp), which return null instead.
"""

from collections.abc import Callable

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from sales_pipeline.tools.profile_source.source import REES46_COLUMNS

EVENT_TYPES = ("view", "cart", "remove_from_cart", "purchase")
EVENT_TIME_FORMAT = "yyyy-MM-dd HH:mm:ss z"  # "2019-10-01 00:00:04 UTC"
UUID_PATTERN = r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
PRICE_PATTERN = r"^\d+\.\d{2}$"  # non-negative, exactly 2 decimals
PRICE_QUANTILES = (0.01, 0.25, 0.5, 0.75, 0.99, 0.999)


def _event_time(raw_column: str) -> Column:

    return F.try_to_timestamp(F.col(raw_column), F.lit(EVENT_TIME_FORMAT))


def _long(raw_column: str) -> Column:

    return F.col(raw_column).try_cast("long")


# What a valid (non-null) value of each column looks like; columns without a rule
# (category_code, brand) are free text. Functions, not Columns: a Column needs a running
# SparkContext, which doesn't exist yet at import time.
VALID: dict[str, Callable[[], Column]] = {
    "event_time": lambda: _event_time("event_time").isNotNull(),
    "event_type": lambda: F.col("event_type").isin(*EVENT_TYPES),
    "product_id": lambda: _long("product_id").isNotNull(),
    "category_id": lambda: _long("category_id").isNotNull(),
    "price": lambda: F.col("price").rlike(PRICE_PATTERN),
    "user_id": lambda: _long("user_id").isNotNull(),
    "user_session": lambda: F.col("user_session").rlike(UUID_PATTERN),
}


def parse_events(raw: DataFrame) -> DataFrame:
    """Typed columns: event_time timestamp, ids long, price decimal(10,2); invalid -> null."""

    return raw.withColumns(
        {
            "event_time": _event_time("event_time"),
            "product_id": _long("product_id"),
            "category_id": _long("category_id"),
            "price": F.col("price").try_cast("decimal(10,2)"),
            "user_id": _long("user_id"),
        }
    )


def file_summary(events: DataFrame) -> DataFrame:
    """One row per file: rows, rows per event type, first and last event_time."""

    return (
        events.groupBy("file")
        .agg(
            F.count("*").alias("rows"),
            *[F.count_if(F.col("event_type") == t).alias(t) for t in EVENT_TYPES],
            F.min("event_time").alias("first_event"),
            F.max("event_time").alias("last_event"),
        )
        .orderBy("first_event")
    )


def time_order(events: DataFrame) -> DataFrame:
    """Is each file sorted by event_time? One row per file.

    `out_of_order_seconds` counts the seconds (event_time has 1 s resolution) with a row
    placed before some row of an earlier second; 0 means the file is sorted.

    Comparing each row with the previous one (a lag() window ordered by row_id) would sort
    all rows of a file in a single task. Grouping by second first shrinks a month to ~2.6M
    rows (first and last row_id of each second), and only those go through the window.
    """

    earlier_seconds = (
        Window.partitionBy("file").orderBy("event_time").rowsBetween(Window.unboundedPreceding, -1)
    )
    return (
        events.groupBy("file", "event_time")
        .agg(F.min("row_id").alias("first_row"), F.max("row_id").alias("last_row"))
        .withColumn("latest_earlier_row", F.max("last_row").over(earlier_seconds))
        .groupBy("file")
        .agg(
            F.count("*").alias("distinct_seconds"),
            F.count_if(F.col("first_row") < F.col("latest_earlier_row")).alias(
                "out_of_order_seconds"
            ),
        )
        .orderBy("file")
    )


def column_profile(raw: DataFrame) -> DataFrame:
    """One row per source column: nulls, invalid values (see VALID), approx. distinct values.

    approx_count_distinct (HyperLogLog, ~5% max error by default, much less in practice)
    needs one small sketch per column instead of shuffling every distinct value.
    """

    stats = [
        F.struct(
            F.lit(name).alias("column"),
            F.count_if(F.col(name).isNull()).alias("nulls"),
            F.round(F.count_if(F.col(name).isNull()) * 100 / F.count("*"), 2).alias("null_pct"),
            (
                F.count_if(F.col(name).isNotNull() & ~VALID[name]())
                if name in VALID
                else F.lit(None).cast("long")
            ).alias("invalid"),
            F.approx_count_distinct(name).alias("approx_distinct"),
        )
        for name in REES46_COLUMNS
    ]
    # One aggregation pass for every column, then one output row per column
    return raw.agg(F.array(*stats).alias("stats")).select(F.inline("stats"))


def duplicate_rows(raw: DataFrame) -> DataFrame:
    """Exact duplicates (all source columns equal), as one row.

    - `rows_with_copies`: distinct rows that appear more than once;
    - `extra_copies`: rows a deduplication would remove;
    - `max_copies`: the most times a single row appears.
    """

    copies = raw.groupBy(*REES46_COLUMNS).count().where(F.col("count") > 1)
    return copies.agg(
        F.count("*").alias("rows_with_copies"),
        F.coalesce(F.sum(F.col("count") - 1), F.lit(0)).alias("extra_copies"),
        F.coalesce(F.max("count"), F.lit(0)).alias("max_copies"),
    )


def price_stats(events: DataFrame) -> DataFrame:
    """Price distribution per event type: zeros, min, approx. quantiles, max."""

    quantiles = F.percentile_approx("price", list(PRICE_QUANTILES))
    return (
        events.groupBy("event_type")
        .agg(
            F.count_if(F.col("price") == 0).alias("zero"),
            F.min("price").alias("min"),
            quantiles.alias("q"),
            F.max("price").alias("max"),
        )
        .select(
            "event_type",
            "zero",
            "min",
            # p1, p25, p50, p75, p99, p99_9 (no dots: they mean struct fields in Spark)
            *[
                F.col("q")[i].alias(f"p{q * 100:g}".replace(".", "_"))
                for i, q in enumerate(PRICE_QUANTILES)
            ],
            "max",
        )
        .orderBy("event_type")
    )


def top_values(events: DataFrame, column: str, n: int = 10) -> DataFrame:
    """The n values of a column with the most events, and their share of all events (skew)."""

    total = events.agg(F.count("*").alias("total"))
    return (
        events.groupBy(column)
        .agg(F.count("*").alias("events"))
        .orderBy(F.desc("events"), column)
        .limit(n)
        .crossJoin(total)  # one row: the total next to every top value
        .select(column, "events", F.round(F.col("events") * 100 / F.col("total"), 3).alias("pct"))
        .orderBy(F.desc("events"), column)
    )
