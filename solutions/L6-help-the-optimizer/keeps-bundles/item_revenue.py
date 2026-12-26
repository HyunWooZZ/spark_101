"""L6-3 wrong variant: dropping the filter that failed also keeps the bundles.

`quest show L6-3` has the rules. Run it with `quest check L6-3`.
"""

from pyspark.sql import functions as F

import studio

spark = studio.session()

paid = (
    spark.table("bronze.events")
    .filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
    .dropDuplicates(["event_id"])
)

by_item = paid.groupBy("item_id").agg(
    (F.sum("amount_cents") * 10_000).alias("revenue_micros"),  # BIGINT: micros do not fit in INT
    F.count("*").alias("purchases"),
)
by_item.writeTo("finance.item_revenue").createOrReplace()
print("finance.item_revenue written")
spark.stop()
