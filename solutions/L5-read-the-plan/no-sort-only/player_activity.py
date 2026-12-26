"""L5-2 wrong variant: no sort or repartition, but no shared partitioning either."""

from pyspark.sql import functions as F

import studio

spark = studio.session()

events = spark.table("bronze.events").dropDuplicates(["event_id"])
per_day = events.groupBy("player_id", F.to_date("event_time").alias("day")).count()
activity = per_day.groupBy("player_id").agg(F.count("day").alias("active_days"), F.sum("count").alias("events"))

activity.writeTo("liveops.player_activity").createOrReplace()
print("liveops.player_activity written")
spark.stop()
