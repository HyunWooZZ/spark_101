"""L16-2: a long backfill and the nightly report, in one application.

quest submits finance-app.yaml with this file as its main program.
"""

import threading
import time

from pyspark.sql import functions as F

import studio

spark = studio.session()
sc = spark.sparkContext


def backfill():
    """Recompute a year of checksums: thousands of short tasks."""
    # TODO(L16-2): which pool do this thread's jobs go to?
    spark.range(0, 2 * 10**9, 1, 2_000).select(F.sum(F.col("id") % 7)).collect()
    print("backfill done")


worker = threading.Thread(target=backfill)
worker.start()
time.sleep(10)  # the backfill is well under way when the report starts

# TODO(L16-2): the report stands in line behind every pending backfill task.
#              What decides the order?
sc.addJobTag("report")  # keep: the referee measures the report's wait by this tag
paid = (
    spark.table("bronze.events")
    .filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
    .dropDuplicates(["event_id"])
)
paid.groupBy(F.to_date("event_time").alias("day")).agg(
    F.sum("amount_cents").alias("revenue_cents"),
    F.count("*").alias("purchases"),
).writeTo("finance.daily_revenue").createOrReplace()
sc.removeJobTag("report")
print("finance.daily_revenue written")

worker.join()
