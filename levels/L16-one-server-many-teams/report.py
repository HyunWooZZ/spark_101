"""L16-1: finance's report, with an exploration that must not outlive it.

The SLA (`quest show L16-1`) has the rules. Run it with `quest check L16-1`.
"""

import threading

from pyspark.sql import functions as F

import studio

spark = studio.session()


def explore():
    """An analyst's what-if: far bigger than it looks."""
    try:
        total = spark.range(0, 10**12, 1, 10_000).select(F.sum(F.col("id") % 7)).collect()[0][0]
        print(f"exploration: {total}")
    except Exception as e:  # noqa: BLE001 - an interrupted exploration is fine
        print(f"exploration stopped: {type(e).__name__}")


# TODO: "The exploration stops when we exit." Does it? Make sure it does not
#       outlive the report, without stopping anything else.
explorer = threading.Thread(target=explore, daemon=True)
explorer.start()

paid = (
    spark.table("bronze.events")
    .filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
    .dropDuplicates(["event_id"])
)
daily = paid.groupBy(F.to_date("event_time").alias("day")).agg(
    F.sum("amount_cents").alias("revenue_cents"),
    F.count("*").alias("purchases"),
)
daily.writeTo("finance.daily_revenue").createOrReplace()
print("finance.daily_revenue written")
