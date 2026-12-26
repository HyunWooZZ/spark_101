"""L6-1 reference: XP with built-in functions."""

from pyspark.sql import functions as F

import studio

spark = studio.session()

XP = (
    F.when(F.col("event_type") == "login", 1)
    .when(F.col("event_type") == "match_end", 10)
    .when((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull(), 5)
    .otherwise(0)
)
xp = (
    spark.table("bronze.events")
    .withColumn("xp", XP)
    .filter("xp > 0")
    .dropDuplicates(["event_id"])
    .groupBy("player_id")
    .agg(F.sum("xp").alias("xp"))
)
xp.writeTo("liveops.total_xp").createOrReplace()
print("liveops.total_xp written")
spark.stop()
