"""Silver events: the events as the business sees them: valid, typed, each one once, with
the company's master data, and no personal data.

`to_silver_events`: from bronze, silver keeps
- only the rows that break none of the data contract's rules (`quality.checks`: not corrupt,
  required fields present, a known event type, a well-formed price >= 0, not sent before it
  happened). The others stay in bronze (and go to a quarantine table in TODO 6.5);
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

`enrich_events` then
- takes each product's category from the ERP (the master data), not from the event: the
  source reclassifies 60% of the products in December, often absurdly (TODO 4.4);
- splits the category code into levels (`electronics.smartphone` -> `electronics`,
  `smartphone`);
- normalizes the free text (brand, category code): trimmed, lowercase, null when empty;
- replaces `user_id` with `user_hash`, a salted hash: the same user always gets the same
  hash, so analyses still count and follow users, but silver can't say who they are.
"""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from sales_pipeline.quality.checks import with_failures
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

    valid = with_failures(bronze).filter(F.size("_failures") == 0)
    # Re-sent: the copies share the event_id; keep the first delivered
    once = keep_first(df=valid, key=["event_id"], order=["sent_at", "_source_file"])
    # Source duplicates: no shared id, only the same content. Compared field by field rather
    # than by a hash of the fields: exact, and nothing to store (a stored hash pays off when
    # comparing with rows of other tables or runs, e.g. MERGE in TODO 7.3)
    unique = keep_first(df=once, key=CONTENT_COLUMNS, order=["sent_at", "event_id"])
    return unique.select(
        *EVENT_COLUMNS,
        "_source_file",
        # The UTC day: build_spark pins the session time zone to UTC
        F.to_date("event_time").alias("event_date"),
    )


# The deepest category code in the ERP has 4 levels (electronics.audio.music_tools.piano)
CATEGORY_LEVELS = 4


def clean_text(text: Column) -> Column:
    """Trimmed and lowercase; null when nothing is left (`" "` and `""` mean unknown too)."""

    return F.nullif(F.lower(F.trim(text)), F.lit(""))


def enrich_events(
    events: DataFrame, products: DataFrame, categories: DataFrame, user_hash_salt: str
) -> DataFrame:
    """Silver events (`to_silver_events`) + the ERP's category, category levels, clean text,
    the user hashed.

    `products` and `categories`: one snapshot of each ERP table (at least `product_id`,
    `category_id` / `category_id`, `category_code`). A product the ERP doesn't know keeps the
    event's own category. The salt is a secret (Settings.user_hash_salt); note that, as a
    literal, it shows in the query plan (`explain()`, the Spark UI's SQL tab).
    """

    master = products.select("product_id", F.col("category_id").alias("_erp_category_id")).join(
        categories.select(
            F.col("category_id").alias("_erp_category_id"),
            F.col("category_code").alias("_erp_category_code"),
        ),
        "_erp_category_id",
        "left",
    )
    # One row per product: small enough to copy whole to every task (a broadcast join),
    # instead of shuffling the events by product_id to meet it
    joined = events.join(F.broadcast(master), "product_id", "left")
    # Every ERP product has a category: a null one means the product isn't in the ERP
    in_erp = F.col("_erp_category_id").isNotNull()
    # Not coalesce(): an ERP category without a code is the answer, not a gap to fill with
    # the event's code (December gives codes to products that had none)
    category_code = clean_text(
        F.when(in_erp, F.col("_erp_category_code")).otherwise(F.col("category_code"))
    )
    levels = F.split(category_code, r"\.")
    return joined.select(
        "event_id",
        "event_time",
        "event_type",
        "product_id",
        F.when(in_erp, F.col("_erp_category_id"))
        .otherwise(F.col("category_id"))
        .alias("category_id"),
        category_code.alias("category_code"),
        # try_element_at: null past the last level (element_at raises in ANSI mode)
        *[
            F.try_element_at(levels, F.lit(level)).alias(f"category_l{level}")
            for level in range(1, CATEGORY_LEVELS + 1)
        ],
        clean_text(F.col("brand")).alias("brand"),
        "price",
        F.sha2(F.concat(F.lit(user_hash_salt), F.col("user_id").cast("string")), 256).alias(
            "user_hash"
        ),
        "user_session",
        "sent_at",
        "_source_file",
        "event_date",
    )
