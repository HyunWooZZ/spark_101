"""L3-2: finance's revenue job, surviving a Spark Connect server restart.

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

# TODO: If anything below fails, this job dies and finance gets nothing.
#       Make the whole job retry, and make sure a second run cannot add the
#       same rows again.
spark.sql(f"CREATE TABLE IF NOT EXISTS {TABLE} (day DATE, revenue_cents BIGINT, purchases BIGINT)")
daily.writeTo(TABLE).append()

studio.phase("written")

days = spark.table(TABLE).count()
print(f"{TABLE}: {days} days")
