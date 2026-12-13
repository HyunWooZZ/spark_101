"""L6-1: season XP without Python in the hot path.

The SLA (`quest show L6-1`) has the rules. Run it with `quest check L6-1`.
"""

from pyspark.sql import functions as F
from pyspark.sql.types import LongType

import studio

spark = studio.session()


# TODO: Every row goes to a Python worker and back for this. Express the same
#       rule with built-in functions, and remove the UDF.
@F.udf(returnType=LongType())
def xp_of(event_type, amount_cents):
    if event_type == "login":
        return 1
    if event_type == "match_end":
        return 10
    if event_type == "purchase" and amount_cents is not None:
        return 5
    return 0


xp = (
    spark.table("bronze.events")
    .dropDuplicates(["event_id"])
    .withColumn("xp", xp_of("event_type", "amount_cents"))
    .filter("xp > 0")
    .groupBy("player_id")
    .agg(F.sum("xp").alias("xp"))
)
xp.writeTo("liveops.total_xp").createOrReplace()
print("liveops.total_xp written")
