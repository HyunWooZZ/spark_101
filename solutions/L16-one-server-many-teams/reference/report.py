"""L16-1 reference: tag the exploration, interrupt the tag when the report is done.

`quest show L16-1` has the rules. Run it with `quest check L16-1`.
"""

import threading

from pyspark.errors import PySparkException
from pyspark.sql import functions as F

import studio

spark = studio.session()


def explore():
    """An analyst's what-if: far bigger than it looks."""
    spark.addTag("exploration")  # tags are per thread
    try:
        total = spark.range(0, 10**12, 1, 10_000).select(F.sum(F.col("id") % 7)).collect()[0][0]
        print(f"exploration: {total}")
    except PySparkException as e:  # an interrupted exploration is fine
        print(f"exploration stopped: {type(e).__name__}")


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
try:
    daily.writeTo("finance.daily_revenue").createOrReplace()
    print("finance.daily_revenue written")
finally:
    # Also when the report fails: nobody is left to wait for the exploration.
    spark.interruptTag("exploration")
    explorer.join(timeout=60)
    spark.stop()
