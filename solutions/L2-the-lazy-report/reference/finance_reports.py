"""L2-1 reference: two reports from one read of bronze.events."""

from pyspark.sql import functions as F

import studio

spark = studio.session()

paid = (
    spark.table("bronze.events")
    .filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
    .dropDuplicates(["event_id"])
    .cache()
)

daily = paid.groupBy(F.to_date("event_time").alias("day")).agg(
    F.sum("amount_cents").alias("revenue_cents"),
    F.count("*").alias("purchases"),
)
daily.writeTo("finance.daily_revenue").createOrReplace()

by_country = paid.groupBy("country").agg(
    F.sum("amount_cents").alias("revenue_cents"),
    F.count("*").alias("purchases"),
)
by_country.writeTo("finance.country_revenue").createOrReplace()

paid.unpersist()
print("finance reports written")
