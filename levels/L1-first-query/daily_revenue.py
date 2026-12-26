"""L1-2: finance's daily revenue, from bronze.events into finance.daily_revenue.

`quest show L1-2` has the rules. Run it with `quest check L1-2`.
"""

from pyspark.sql import functions as F

import studio

spark = studio.session()

events = spark.table("bronze.events")

# The previous owner's version. Finance says the numbers are "a bit high,
# and the purchase counts are off".
#
# TODO(L1-2): which events count as revenue, and which of those earned nothing?
# TODO(L1-2): how many times may one event_id count?
daily = (
    events.groupBy(F.to_date("event_time").alias("day"))
    .agg(
        F.sum("amount_cents").alias("revenue_cents"),
        F.count("*").alias("purchases"),
    )
)

daily.writeTo("finance.daily_revenue").createOrReplace()
print("finance.daily_revenue written")
spark.stop()
