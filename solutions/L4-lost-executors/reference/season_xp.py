"""L4 reference: the season leaderboard, a score that decays every day.

`quest show L4-1` has the rules. Keep studio.phase("checkpointed")
right after the loop: L4-2 kills the executors there.
Run it with `quest check L4-1` and `quest check L4-2`.
"""

from pyspark.sql import functions as F

import studio

spark = studio.session()
DAILY, CHECKPOINT = "liveops.season_xp_daily", "liveops.season_xp_checkpoint"

XP = (
    F.when(F.col("event_type") == "login", 1)
    .when(F.col("event_type") == "match_end", 10)
    .when((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull(), 5)
    .otherwise(0)
)

events = spark.table("bronze.events").withColumn("xp", XP).filter("xp > 0").dropDuplicates(["event_id"])
try:
    # Thirty days of the loop read this. Computed once and written by day, each of
    # them reads its own partition instead of bronze.events again.
    events.groupBy(F.to_date("event_time").alias("day"), "player_id").agg(F.sum("xp").alias("xp")).writeTo(
        DAILY
    ).partitionedBy("day").createOrReplace()
    day_xp = spark.table(DAILY)
    days = [r["day"] for r in day_xp.select("day").distinct().orderBy("day").collect()]

    season = None
    for i, day in enumerate(days):
        today = day_xp.filter(F.col("day") == F.lit(day)).select("player_id", F.col("xp").alias("today"))
        if season is None:
            season = today.select("player_id", F.col("today").alias("xp"))
        else:
            # Yesterday's score decays, then today's XP is added.
            season = season.join(today, "player_id", "full_outer").select(
                "player_id",
                F.expr("coalesce(xp, 0) * 9 div 10 + coalesce(today, 0)"),
            ).toDF("player_id", "xp")
        # Every 5 days, write the running season to a table and continue from it:
        # the lineage starts over, and the data outlives any executor.
        if i % 5 == 4:
            season.writeTo(CHECKPOINT).createOrReplace()
            season = spark.table(CHECKPOINT)

    studio.phase("checkpointed")

    season.writeTo("liveops.season_xp").createOrReplace()
    print(f"liveops.season_xp written for {len(days)} days")
finally:
    for table in (DAILY, CHECKPOINT):  # this job's own; nobody else reads them
        spark.sql(f"DROP TABLE IF EXISTS {table}")
    spark.stop()
