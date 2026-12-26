"""L5-2 one shuffle: partition by player, deduplicate within it."""

from pyspark.sql import functions as F

import studio

spark = studio.session()

events = spark.table("bronze.events").repartition("player_id").dropDuplicates(["player_id", "event_id"])
per_day = events.groupBy("player_id", F.to_date("event_time").alias("day")).count()
activity = per_day.groupBy("player_id").agg(F.count("day").alias("active_days"), F.sum("count").alias("events"))

activity.writeTo("liveops.player_activity").createOrReplace()
print("liveops.player_activity written")
spark.stop()
