"""L13-1 reference: let AQE call the whale's partition skewed at this data size.

`quest show L13-1` has the rules. Run it with `quest check L13-1`.
"""

from pyspark.sql import functions as F

import studio

spark = studio.session()

# The platform rules for this server. Keep them.
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128k")
spark.conf.set("spark.sql.adaptive.coalescePartitions.minPartitionSize", "64k")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256k")

# Two tables come from the same events: read and deduplicate them once.
events = spark.table("bronze.events").select("event_id", "player_id", "event_time").dropDuplicates(["event_id"]).cache()
try:
    events.groupBy("player_id").agg(F.count("*").alias("season_events")).writeTo(
        "liveops.player_totals"
    ).createOrReplace()

    regulars = spark.table("liveops.player_totals").filter(F.col("season_events") >= 30)
    days = (
        events.join(regulars, "player_id")
        .groupBy(F.to_date("event_time").alias("day"))
        .agg(F.count("*").alias("events"))
    )
    days.writeTo("liveops.regular_days").createOrReplace()
finally:
    events.unpersist()  # the shared server's memory, also after a failure
print("liveops.player_totals and liveops.regular_days written")
spark.stop()
