"""L7-1 reference: filter first, deduplicate narrow rows, join the small result."""

from pyspark.sql import functions as F

import studio

spark = studio.session()

players = spark.table("bronze.players").select("player_id", "tier")
per_player = (
    spark.table("bronze.events")
    .filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
    .select("event_id", "player_id", "amount_cents")
    .dropDuplicates(["event_id"])
    .groupBy("player_id")
    .agg(F.sum("amount_cents").alias("revenue_cents"), F.count("*").alias("purchases"))
)
tier_revenue = (
    per_player.join(players, "player_id")
    .groupBy("tier")
    .agg(F.sum("revenue_cents").alias("revenue_cents"), F.sum("purchases").alias("purchases"))
)
tier_revenue.writeTo("finance.tier_revenue").createOrReplace()
print("finance.tier_revenue written")
spark.stop()
