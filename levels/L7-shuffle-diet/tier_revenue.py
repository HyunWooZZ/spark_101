"""L7-1: paid revenue by player tier, on a shuffle diet.

`quest show L7-1` has the rules. Run it with `quest check L7-1`.
"""

from pyspark.sql import functions as F

import studio

spark = studio.session()

events = spark.table("bronze.events")
players = spark.table("bronze.players").select("player_id", "tier")

# TODO(L7-1): four rows of output, and the whole event table crosses the
#             network twice on the way. What does each shuffle carry, and does
#             it need to?
tier_revenue = (
    events.join(players, "player_id")
    .repartition(200)
    .dropDuplicates(["event_id"])
    .filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
    .groupBy("tier")
    .agg(F.sum("amount_cents").alias("revenue_cents"), F.count("*").alias("purchases"))
)

tier_revenue.writeTo("finance.tier_revenue").createOrReplace()
print("finance.tier_revenue written")
spark.stop()
