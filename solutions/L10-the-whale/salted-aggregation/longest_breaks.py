"""L10-1 wrong variant: salting the final aggregation; the window still holds the whale.

`quest show L10-1` has the rules. Run it with `quest check L10-1`.
"""

from pyspark.sql import Window
from pyspark.sql import functions as F

import studio

spark = studio.session()

# Small executors: AQE aims for 128 KB shuffle partitions. Keep it.
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128k")
spark.conf.set("spark.sql.adaptive.coalescePartitions.minPartitionSize", "64k")

events = (
    spark.table("bronze.events")
    .dropDuplicates(["event_id"])
    .select("player_id", "event_time", F.to_date("event_time").alias("day"))
)

by_player = Window.partitionBy("player_id").orderBy("event_time")
gaps = (
    events.withColumn("prev_time", F.lag("event_time").over(by_player))
    .withColumn("prev_day", F.lag("day").over(by_player))
    .filter(F.col("prev_day") == F.col("day"))
    .withColumn(
        "gap_s",
        F.floor((F.unix_micros("event_time") - F.unix_micros("prev_time")) / 1_000_000),
    )
)
salted = gaps.withColumn("salt", F.abs(F.hash("event_time")) % 16).groupBy("player_id", "salt").agg(F.max("gap_s").alias("m"))
breaks = salted.groupBy("player_id").agg(F.max("m").cast("long").alias("longest_break_s"))

breaks.writeTo("liveops.longest_breaks").createOrReplace()
print("liveops.longest_breaks written")
spark.stop()
