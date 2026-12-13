"""L3-1: live ops' player stats, computed in the cluster.

The SLA (`quest show L3-1`) has the rules. Run it with `quest check L3-1`.
"""

from pyspark.sql import functions as F

import studio

spark = studio.session()

events = spark.table("bronze.events").select("event_id", "player_id", "event_type", "amount_cents")

# The previous owner knew pandas better than Spark.
# TODO: Every row of bronze.events travels to this machine here. Compute the
#       same table with DataFrame operations instead, and write it directly.
pdf = events.toPandas()
pdf = pdf.drop_duplicates("event_id")
paid = pdf[(pdf.event_type == "purchase") & pdf.amount_cents.notna()]
matches = pdf[pdf.event_type == "match_end"]
stats = (
    paid.groupby("player_id")
    .agg(purchases=("event_id", "count"), spent_cents=("amount_cents", "sum"))
    .join(matches.groupby("player_id").agg(matches=("event_id", "count")), how="outer")
    .fillna(0)
    .astype("int64")
    .reset_index()
)

spark.createDataFrame(stats).writeTo("liveops.player_stats").createOrReplace()
print("liveops.player_stats written")
