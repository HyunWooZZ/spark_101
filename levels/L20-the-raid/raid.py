"""L20-1: the nightly job, as it was before you arrived.

quest restarts the Connect server at studio.phase("revenue_written") and kills
every executor at studio.phase("breaks_written"). Keep those calls where they
are. Run it with `quest check L20-1`.
"""

import threading

from pyspark.errors import PySparkException
from pyspark.sql import Window
from pyspark.sql import functions as F

import studio

spark = studio.session()
# The platform rules for this server. Keep them.
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128k")
spark.conf.set("spark.sql.adaptive.coalescePartitions.minPartitionSize", "64k")


def explore():
    """An analyst's what-if, started beside the job."""
    try:
        print("exploration:", spark.range(0, 10**12, 1, 10_000).select(F.sum(F.col("id") % 7)).collect()[0][0])
    except PySparkException as e:
        print(f"exploration stopped: {type(e).__name__}")


threading.Thread(target=explore, daemon=True).start()

# "Cut the lineage once, reuse it everywhere."
events = spark.table("bronze.events").dropDuplicates(["event_id"]).localCheckpoint()
events.createOrReplaceTempView("events")

# Finance: daily revenue.
rows = spark.table("events").toPandas()  # "pandas is easier to read"
rows = rows[(rows["event_type"] == "purchase") & rows["amount_cents"].notna()]
rows["day"] = rows["event_time"].dt.date
daily = rows.groupby("day").agg(revenue_cents=("amount_cents", "sum"), purchases=("amount_cents", "size")).reset_index()
daily["revenue_cents"] = daily["revenue_cents"].astype("int64")
spark.createDataFrame(daily).writeTo("finance.daily_revenue").createOrReplace()
print("finance.daily_revenue written")

studio.phase("revenue_written")

# Live ops: longest breaks.
with_day = spark.table("events").select("player_id", "event_time", F.to_date("event_time").alias("day"))
by_player = Window.partitionBy("player_id").orderBy("event_time")
gaps = (
    with_day.withColumn("prev_time", F.lag("event_time").over(by_player))
    .withColumn("prev_day", F.lag("day").over(by_player))
    .filter(F.col("prev_day") == F.col("day"))
    .withColumn("gap_s", F.floor((F.unix_micros("event_time") - F.unix_micros("prev_time")) / 1_000_000))
)
gaps.groupBy("player_id").agg(F.max("gap_s").cast("long").alias("longest_break_s")).writeTo(
    "liveops.longest_breaks"
).createOrReplace()
print("liveops.longest_breaks written")

studio.phase("breaks_written")

# Live ops: regulars per day.
spark.table("events").groupBy("player_id").agg(F.count("*").alias("season_events")).writeTo(
    "liveops.player_totals"
).createOrReplace()
regulars = spark.table("liveops.player_totals").filter(F.col("season_events") >= 30)
spark.table("events").join(regulars, "player_id").groupBy(F.to_date("event_time").alias("day")).agg(
    F.count("*").alias("events")
).writeTo("liveops.regular_days").createOrReplace()
print("liveops.regular_days written")
