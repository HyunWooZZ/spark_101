"""L3-2 wrong variant: an idempotent write, but no retry after the restart.

quest kills the server right after studio.phase("written"). Keep that call
where it is. Run it with `quest check L3-2`.
"""

from pyspark.sql import functions as F

import studio

TABLE = "finance.daily_revenue"

spark = studio.session()

paid = (
    spark.table("bronze.events")
    .filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
    .dropDuplicates(["event_id"])
)
daily = paid.groupBy(F.to_date("event_time").alias("day")).agg(
    F.sum("amount_cents").alias("revenue_cents"),
    F.count("*").alias("purchases"),
)

daily.writeTo(TABLE).createOrReplace()

studio.phase("written")

days = spark.table(TABLE).count()
print(f"{TABLE}: {days} days")
spark.stop()
