"""L6-1: season XP without Python in the hot path.

`quest show L6-1` has the rules. Run it with `quest check L6-1`.
"""

from pyspark.sql import functions as F
from pyspark.sql.types import LongType

import studio

spark = studio.session()


# TODO(L6-1): every row goes to a Python worker and back for this. Which
#             built-in functions express the same rule?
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
    .withColumn("xp", xp_of("event_type", "amount_cents"))
    .filter("xp > 0")
    .dropDuplicates(["event_id"])
    .groupBy("player_id")
    .agg(F.sum("xp").alias("xp"))
)
xp.writeTo("liveops.total_xp").createOrReplace()
print("liveops.total_xp written")
spark.stop()
