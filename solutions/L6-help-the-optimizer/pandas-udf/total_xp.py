"""L6-1 wrong variant: a vectorized pandas UDF is still Python in the hot path."""

import pandas as pd
from pyspark.sql import functions as F

import studio

spark = studio.session()


@F.pandas_udf("long")
def xp_of(event_type: pd.Series, amount_cents: pd.Series) -> pd.Series:
    xp = pd.Series(0, index=event_type.index, dtype="int64")
    xp[event_type == "login"] = 1
    xp[event_type == "match_end"] = 10
    xp[(event_type == "purchase") & amount_cents.notna()] = 5
    return xp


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
