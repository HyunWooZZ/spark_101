"""L5-2 reference: deduplicate, then partition by player once for both aggregations."""

from pyspark.sql import functions as F

import studio

spark = studio.session()

events = spark.table("bronze.events").dropDuplicates(["event_id"]).repartition("player_id")
per_day = events.groupBy("player_id", F.to_date("event_time").alias("day")).count()
activity = per_day.groupBy("player_id").agg(F.count("day").alias("active_days"), F.sum("count").alias("events"))

activity.writeTo("liveops.player_activity").createOrReplace()
print("liveops.player_activity written")
spark.stop()
