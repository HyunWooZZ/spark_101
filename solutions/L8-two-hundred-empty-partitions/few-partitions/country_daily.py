"""L8-1 wrong variant: a hand-tuned count of 2, right for this data size only.

`quest show L8-1` has the rules. Run it with `quest check L8-1`.
"""

from pyspark.sql import functions as F

import studio

spark = studio.session()

spark.conf.set("spark.sql.adaptive.enabled", "false")
spark.conf.set("spark.sql.shuffle.partitions", "2")

paid = (
    spark.table("bronze.events")
    .filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
    .dropDuplicates(["event_id"])
)
daily = paid.groupBy(F.to_date("event_time").alias("day"), "country").agg(
    F.sum("amount_cents").alias("revenue_cents"),
    F.count("*").alias("purchases"),
)
daily.writeTo("finance.country_daily").createOrReplace()
print("finance.country_daily written")
spark.stop()
