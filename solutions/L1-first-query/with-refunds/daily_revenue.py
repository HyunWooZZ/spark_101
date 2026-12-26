"""L1-2 wrong variant: refunds count as revenue."""

from pyspark.sql import functions as F

import studio

spark = studio.session()

paid = (
    spark.table("bronze.events")
    .filter(F.col("event_type").isin("purchase", "refund") & F.col("amount_cents").isNotNull())
    .dropDuplicates(["event_id"])
)
daily = paid.groupBy(F.to_date("event_time").alias("day")).agg(
    F.sum("amount_cents").alias("revenue_cents"),
    F.count("*").alias("purchases"),
)
daily.writeTo("finance.daily_revenue").createOrReplace()
print("finance.daily_revenue written")
spark.stop()
