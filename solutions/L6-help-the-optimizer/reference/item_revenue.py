"""L6-3 reference: try_cast where a non-number is expected, BIGINT where values grow.

The SLA (`quest show L6-3`) has the rules. Run it with `quest check L6-3`.
"""

from pyspark.sql import functions as F

import studio

spark = studio.session()

paid = (
    spark.table("bronze.events")
    .filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
    .dropDuplicates(["event_id"])
)

# Store items have ids like "i012"; bundles have plain numbers.
store = paid.filter(F.expr("try_cast(item_id AS INT)").isNull())
by_item = store.groupBy("item_id").agg(
    (F.sum("amount_cents") * 10_000).alias("revenue_micros"),  # BIGINT: micros do not fit in INT
    F.count("*").alias("purchases"),
)
by_item.writeTo("finance.item_revenue").createOrReplace()
print("finance.item_revenue written")
