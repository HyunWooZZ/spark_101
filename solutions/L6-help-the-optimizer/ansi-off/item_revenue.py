"""L6-3 wrong variant: ANSI off, Spark 3 semantics, silent overflow.

`quest show L6-3` has the rules. Run it with `quest check L6-3`.
"""

from pyspark.sql import functions as F

import studio

spark = studio.session()
spark.conf.set("spark.sql.ansi.enabled", "false")

paid = (
    spark.table("bronze.events")
    .filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
    .dropDuplicates(["event_id"])
)

# Store items have ids like "i012"; bundles have plain numbers.
store = paid.filter(F.col("item_id").cast("int").isNull())
by_item = store.groupBy("item_id").agg(
    (F.sum("amount_cents") * 10_000).cast("int").alias("revenue_micros"),  # the dashboard's column is INT
    F.count("*").alias("purchases"),
)
by_item.writeTo("finance.item_revenue").createOrReplace()
print("finance.item_revenue written")
spark.stop()
