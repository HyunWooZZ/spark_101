"""L6-3: the catalog's revenue per item, written for Spark 3.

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

# TODO(L6-3): both lines below worked on Spark 3. Did they work correctly?
# Store items have ids like "i012"; bundles have plain numbers.
store = paid.filter(F.col("item_id").cast("int").isNull())
by_item = store.groupBy("item_id").agg(
    (F.sum("amount_cents") * 10_000).cast("int").alias("revenue_micros"),  # the dashboard's column is INT
    F.count("*").alias("purchases"),
)
by_item.writeTo("finance.item_revenue").createOrReplace()
print("finance.item_revenue written")
spark.stop()
