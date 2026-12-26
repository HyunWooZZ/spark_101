"""L2-1 wrong variant: the cache is never given back."""

from pyspark.sql import functions as F

import studio

spark = studio.session()

# Only the columns the reports use: a cache keeps every column it is given.
paid = (
    spark.table("bronze.events")
    .filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
    .select("event_id", "event_time", "country", "amount_cents")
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
print("finance reports written")
spark.stop()
