"""L9-1: what big spenders do each day, without a sort-merge join.

`quest show L9-1` has the rules. Run it with `quest check L9-1`.
"""

from pyspark.sql import functions as F

import studio

spark = studio.session()

# The platform team's rule since a "small" table filled a driver's memory:
# nothing over 1 MB is broadcast. Keep it.
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "1m")
# TODO(L9-1): "AQE caused a regression in 2021, keep it off." Which join does
#             the planner pick without it, and why?
spark.conf.set("spark.sql.adaptive.enabled", "false")

raw = spark.table("bronze.events")
events = raw.dropDuplicates(["event_id"])
big_spenders = (
    raw.filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
    .dropDuplicates(["event_id"])
    .groupBy("player_id")
    .agg(F.sum("amount_cents").alias("spent"))
    .filter(F.col("spent") >= 20000)
    .select("player_id")
)
days = (
    events.join(big_spenders, "player_id")
    .groupBy(F.to_date("event_time").alias("day"))
    .agg(F.count("*").alias("events"))
)
days.writeTo("trust.big_spender_days").createOrReplace()
print("trust.big_spender_days written")
spark.stop()
