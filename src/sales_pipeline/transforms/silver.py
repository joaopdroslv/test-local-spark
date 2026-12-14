"""Silver events: the events as the business sees them: valid, typed, each one once.

From bronze, silver keeps
- only the rows it can use: not corrupt, with an `event_id` and an `event_time`. The others
  stay in bronze (and go to a quarantine table in TODO 6.5);
- each event once. Two kinds of duplicates reach bronze:
  - **re-sent events**: the same `event_id` delivered again (the contract's at-least-once
    delivery: a batch re-sent after a producer crash, even with a later `event_time`,
    because the producer restarts its replay clock);
  - **the dataset's own exact duplicates**: different `event_id`s (they are different
    source rows), every other field equal (0.14% of the source, up to 82 copies of a row);
  of each, the copy delivered first is kept;
- the contract's fields with their types (bronze already parsed them: `event_time` is a
  timestamp, `price` a decimal), `_source_file` (the landing batch the row came from) and
  `event_date`, the UTC day of `event_time`: silver's partition, how analyses query it.
"""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from sales_pipeline.schemas import LANDING_EVENT_SCHEMA

EVENT_COLUMNS = LANDING_EVENT_SCHEMA.fieldNames()

# What happened, without the delivery details: two rows equal on all of these are the same
# event, whatever their `event_id` (a source duplicate) or `sent_at` (a re-sent batch)
CONTENT_COLUMNS = [name for name in EVENT_COLUMNS if name not in ("event_id", "sent_at")]


def keep_first(df: DataFrame, key: list[str], order: list[str | Column]) -> DataFrame:
    """One row per `key`: the first one by `order`; the others are dropped.

    `row_number()` over a window instead of `dropDuplicates(key)`: dropDuplicates keeps
    whichever row it meets first, which depends on how the data happens to be split into
    partitions; the window's order makes the choice deterministic (same input, same rows
    kept, run after run). Rows with nulls in `key` are grouped together, like in groupBy.
    """
    window = Window.partitionBy(*key).orderBy(*order)
    return df.withColumn("_row", F.row_number().over(window)).filter("_row = 1").drop("_row")


def to_silver_events(bronze: DataFrame) -> DataFrame:
    """Bronze event rows -> silver events (no particular order)."""
    usable = bronze.filter(
        ~F.col("_is_corrupt") & F.col("event_id").isNotNull() & F.col("event_time").isNotNull()
    )
    # Re-sent: the copies share the event_id; keep the first delivered
    once = keep_first(usable, ["event_id"], ["sent_at", "_source_file"])
    # Source duplicates: no shared id, only the same content. Compared field by field rather
    # than by a hash of the fields: exact, and nothing to store (a stored hash pays off when
    # comparing with rows of other tables or runs, e.g. MERGE in TODO 7.3)
    unique = keep_first(once, CONTENT_COLUMNS, ["sent_at", "event_id"])
    return unique.select(
        *EVENT_COLUMNS,
        "_source_file",
        # The UTC day: build_spark pins the session time zone to UTC
        F.to_date("event_time").alias("event_date"),
    )
