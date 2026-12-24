"""L13-1 alternative: count per player and day before the join, so no key is heavy.

`quest show L13-1` has the rules. Run it with `quest check L13-1`.
"""

from pyspark.sql import functions as F

import studio

spark = studio.session()

# The platform rules for this server. Keep them.
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128k")
spark.conf.set("spark.sql.adaptive.coalescePartitions.minPartitionSize", "64k")

events = spark.table("bronze.events").dropDuplicates(["event_id"])
events.groupBy("player_id").agg(F.count("*").alias("season_events")).writeTo(
    "liveops.player_totals"
).createOrReplace()

regulars = spark.table("liveops.player_totals").filter(F.col("season_events") >= 30)
# One row per player and day: the whale brings thirty rows to the join, not 180,000.
per_day = events.groupBy("player_id", F.to_date("event_time").alias("day")).agg(F.count("*").alias("events"))
days = per_day.join(regulars, "player_id").groupBy("day").agg(F.sum("events").alias("events"))
days.writeTo("liveops.regular_days").createOrReplace()
print("liveops.player_totals and liveops.regular_days written")
