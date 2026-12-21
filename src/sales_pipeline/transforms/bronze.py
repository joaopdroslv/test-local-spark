"""Bronze: the landing events as received, plus what is needed to trace and reprocess them.

Bronze keeps everything and judges nothing: every line that arrived becomes a row, even one
that isn't valid JSON. Each row has
- the contract's fields, parsed with LANDING_EVENT_SCHEMA (best effort: null where a value
  doesn't fit its type);
- `_raw`: the line exactly as received. Nothing is lost: fields the schema doesn't know yet
  stay in it, and the quality checks (TODO 6.4) validate values on it, because parsing
  coerces some invalid ones silently (`"price": "12,50"` becomes 1250.00, verified);
- `_is_corrupt`: the line isn't a JSON object, or a value doesn't fit its type;
- where and when it came from: `_source_file`, `_landing_date` / `_landing_hour` (the
  arrival partition of landing) and `_ingested_at`.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from sales_pipeline.schemas import LANDING_EVENT_SCHEMA

CORRUPT_COLUMN = "_corrupt_record"

# The contract's fields plus a column where from_json puts the whole line when it can't
# parse it fully (broken JSON, or a value that doesn't fit its type)
_PARSE_SCHEMA = StructType(
    [*LANDING_EVENT_SCHEMA.fields, StructField(CORRUPT_COLUMN, StringType())]
)


def to_bronze(lines: DataFrame, ingested_at: Column) -> DataFrame:
    """Landing lines -> bronze rows.

    `lines`: the landing files read as text: `value` (one line), `date` and `hour` (Spark's
    partition discovery of the `date=` / `hour=` folders) and `_source_file`.
    """

    parsed = F.from_json(
        "value",
        _PARSE_SCHEMA,
        # PERMISSIVE: never fail, never drop: an unparsable line keeps its row
        {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": CORRUPT_COLUMN},
    )
    return lines.select(parsed.alias("event"), "*").select(
        *[F.col(f"event.{field}") for field in LANDING_EVENT_SCHEMA.fieldNames()],
        F.col("value").alias("_raw"),
        # An empty line parses to null itself; a broken one, to nulls plus the corrupt column
        (F.col("event").isNull() | F.col(f"event.{CORRUPT_COLUMN}").isNotNull()).alias(
            "_is_corrupt"
        ),
        "_source_file",
        F.col("date").alias("_landing_date"),
        F.col("hour").alias("_landing_hour"),
        ingested_at.alias("_ingested_at"),
    )
