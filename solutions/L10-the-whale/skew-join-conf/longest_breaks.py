"""L10-1 wrong variant: lower AQE skew-join thresholds; a window is not a join.

`quest show L10-1` has the rules. Run it with `quest check L10-1`.
"""

from pyspark.sql import Window
from pyspark.sql import functions as F

import studio

spark = studio.session()

# Small executors: AQE aims for 128 KB shuffle partitions. Keep it.
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128k")
spark.conf.set("spark.sql.adaptive.coalescePartitions.minPartitionSize", "64k")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256k")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "2")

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
breaks = gaps.groupBy("player_id").agg(F.max("gap_s").cast("long").alias("longest_break_s"))

breaks.writeTo("liveops.longest_breaks").createOrReplace()
print("liveops.longest_breaks written")
spark.stop()
