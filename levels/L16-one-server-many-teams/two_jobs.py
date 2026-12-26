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
    spark.range(0, 4 * 10**9, 1, 4_000).select(F.sum(F.col("id") % 7)).collect()
    print("backfill done")


worker = threading.Thread(target=backfill)


def backfill_finished(tasks):
    """Whether a running stage has finished this many tasks."""
    tracker = sc.statusTracker()
    stages = [tracker.getStageInfo(i) for i in tracker.getActiveStageIds()]
    return any(s and s.numCompletedTasks >= tasks for s in stages)


paid = (
    spark.table("bronze.events")
    .filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
    .dropDuplicates(["event_id"])
)
daily = paid.groupBy(F.to_date("event_time").alias("day")).agg(
    F.sum("amount_cents").alias("revenue_cents"),
    F.count("*").alias("purchases"),
)

# The report comes when the backfill is under way: some of its tasks are done,
# thousands wait. Asking Spark, not sleeping, makes that true on any machine.
worker.start()
while worker.is_alive() and not backfill_finished(50):
    time.sleep(0.1)

# TODO(L16-2): the report stands in line behind every pending backfill task.
#              What decides the order?
sc.addJobTag("report")  # keep: the referee measures the report's wait by this tag
try:
    daily.writeTo("finance.daily_revenue").createOrReplace()
    print("finance.daily_revenue written")
    worker.join()
finally:
    # If the report failed, this ends the backfill too: a failed application
    # must not hold the team's quota until its backfill is done.
    spark.stop()
