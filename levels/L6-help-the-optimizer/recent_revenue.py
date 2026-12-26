"""L6-2: the season's last week of revenue, reading only that week.

`quest show L6-2` has the rules. Run it with `quest check L6-2`.
"""

from pyspark.sql import functions as F

import studio

spark = studio.session()

FIRST_DAY, LAST_DAY = "2026-09-24", "2026-09-30"

# TODO(L6-2): the right days, but how many rows does it read? Look at the
#             BatchScan line of the plan: which filters reach Iceberg?
week = spark.table("bronze.events").filter(
    F.date_format("event_time", "yyyy-MM-dd").between(FIRST_DAY, LAST_DAY)
)

paid = week.filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull()).dropDuplicates(["event_id"])
daily = paid.groupBy(F.to_date("event_time").alias("day")).agg(
    F.sum("amount_cents").alias("revenue_cents"),
    F.count("*").alias("purchases"),
)
daily.writeTo("finance.recent_revenue").createOrReplace()
print("finance.recent_revenue written")
spark.stop()
