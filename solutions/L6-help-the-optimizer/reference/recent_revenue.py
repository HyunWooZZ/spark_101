"""L6-2 reference: filter on event_time itself, so Iceberg prunes the other days."""

from pyspark.sql import functions as F

import studio

spark = studio.session()

START, END = "2026-09-24 00:00:00", "2026-10-01 00:00:00"  # UTC, end exclusive

week = spark.table("bronze.events").filter(
    (F.col("event_time") >= F.lit(START).cast("timestamp")) & (F.col("event_time") < F.lit(END).cast("timestamp"))
)
paid = week.filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull()).dropDuplicates(["event_id"])
daily = paid.groupBy(F.to_date("event_time").alias("day")).agg(
    F.sum("amount_cents").alias("revenue_cents"),
    F.count("*").alias("purchases"),
)
daily.writeTo("finance.recent_revenue").createOrReplace()
print("finance.recent_revenue written")
spark.stop()
