"""L17-2: the backfill, caching the events it reads twice.

quest submits backfill-app.yaml with this file as its main program.
"""

import time

from pyspark.sql import functions as F

import studio

spark = studio.session()
events = (
    spark.table("bronze.events")
    .select("event_id", "player_id", "event_type", "event_time", "amount_cents")
    .dropDuplicates(["event_id"])
    .cache()
)

events.groupBy("player_id").agg(
    F.countDistinct(F.to_date("event_time")).alias("active_days"),
    F.count("*").alias("events"),
).writeTo("liveops.player_activity").createOrReplace()
print("liveops.player_activity written; waiting for the payments export")

time.sleep(60)  # the payments export lands; nothing for executors to do

paid = events.filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
paid.groupBy(F.to_date("event_time").alias("day")).agg(
    F.sum("amount_cents").alias("revenue_cents"),
    F.count("*").alias("purchases"),
).writeTo("finance.daily_revenue").createOrReplace()
print("finance.daily_revenue written")
spark.stop()
