"""L3-1 reference: player stats computed in the cluster."""

from pyspark.sql import functions as F

import studio

spark = studio.session()

paid = (F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull()
stats = (
    spark.table("bronze.events")
    .filter(paid | (F.col("event_type") == "match_end"))
    .dropDuplicates(["event_id"])
    .groupBy("player_id")
    .agg(
        F.count_if(paid).alias("purchases"),
        F.coalesce(F.sum(F.when(paid, F.col("amount_cents"))), F.lit(0)).alias("spent_cents"),
        F.count_if(F.col("event_type") == "match_end").alias("matches"),
    )
)
stats.writeTo("liveops.player_stats").createOrReplace()
print("liveops.player_stats written")
spark.stop()
