"""L7-1 wrong variant: no repartition, but every event is still joined and deduplicated.

`quest show L7-1` has the rules. Run it with `quest check L7-1`.
"""

from pyspark.sql import functions as F

import studio

spark = studio.session()

events = spark.table("bronze.events")
players = spark.table("bronze.players").select("player_id", "tier")

tier_revenue = (
    events.join(players, "player_id")
    .dropDuplicates(["event_id"])
    .filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
    .groupBy("tier")
    .agg(F.sum("amount_cents").alias("revenue_cents"), F.count("*").alias("purchases"))
)

tier_revenue.writeTo("finance.tier_revenue").createOrReplace()
print("finance.tier_revenue written")
spark.stop()
