"""L5-2: live ops' player activity, with fewer shuffles.

The SLA (`quest show L5-2`) has the rules. Run it with `quest check L5-2`.
"""

from pyspark.sql import functions as F

import studio

spark = studio.session()

# TODO: Correct, but count the Exchanges in its plan:
#       spark.table("liveops.player_activity") is fine to explain after a run, or
#       call activity.explain("formatted") before the write.
events = spark.table("bronze.events").dropDuplicates(["event_id"])
per_day = events.groupBy("player_id", F.to_date("event_time").alias("day")).count()
activity = (
    per_day.groupBy("player_id")
    .agg(F.count("day").alias("active_days"), F.sum("count").alias("events"))
    .orderBy(F.desc("events"))
    .repartition(8)
)

activity.writeTo("liveops.player_activity").createOrReplace()
print("liveops.player_activity written")
