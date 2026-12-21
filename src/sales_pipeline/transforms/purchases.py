"""Silver purchases: the order lines of this dataset, each with what led to it in its visit.

A purchase event is one product bought: the source has no baskets (in October only 76 pairs
of purchases share a session and a second), so each one is an order line. Each gets its
visit (`session_id`, the same as in the sessions table: transforms/sessions.py tags both)
and what happened before it in the visit, from window functions over the visit's events:
how long after the visit started it came, and whether the same product was viewed or put in
the cart first (October: 44% carted first, 55% bought straight from a view).
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from sales_pipeline.transforms.sessions import with_visits


def to_purchases(events: DataFrame) -> DataFrame:
    """One row per purchase of the silver `events`, partitioned by the day it happened.

    The events a purchase looks back on must be in `events`: those of its whole visit, which
    may have started the day before. A purchase without a `user_session` (none in the
    source) is kept, a sale all the same, with its visit's columns null.
    """

    tagged = with_visits(events)
    # This product's earlier events in the visit: every row before the current one
    earlier = (
        Window.partitionBy("session_id", "product_id")
        .orderBy("event_time", "event_id")
        .rowsBetween(Window.unboundedPreceding, -1)
    )
    in_visit = F.col("session_id").isNotNull()

    def happened_before(event_type: str):

        # max of a boolean: was any earlier row of that type; null when there is no earlier
        # row (a first event), which is a plain "no"
        seen = F.coalesce(F.max(F.col("event_type") == event_type).over(earlier), F.lit(False))
        return F.when(in_visit, seen)

    return (
        tagged.withColumn("viewed_before", happened_before("view"))
        .withColumn("carted_before", happened_before("cart"))
        .filter(F.col("event_type") == "purchase")
        .select(
            "event_id",
            "event_time",
            "product_id",
            "category_id",
            "category_code",
            "category_l1",
            "category_l2",
            "category_l3",
            "category_l4",
            "brand",
            "price",
            "user_hash",
            "user_session",
            "session_id",
            F.timestamp_diff("SECOND", "session_start", "event_time").alias("seconds_into_session"),
            "viewed_before",
            "carted_before",
            "event_date",
        )
    )
