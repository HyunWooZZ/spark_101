"""L1-2: finance's daily revenue, from bronze.events into finance.daily_revenue.

The SLA (`quest show L1-2`) has the rules. Run it with `quest check L1-2`.
"""

from pyspark.sql import functions as F

import studio

spark = studio.session()

events = spark.table("bronze.events")

# The previous owner's version. Finance says the numbers are "a bit high,
# and the purchase counts are off". Compare it with the SLA, rule by rule.
#
# TODO: Which events count as revenue? Which of those earned nothing?
# TODO: How many times may one event_id count?
daily = (
    events.groupBy(F.to_date("event_time").alias("day"))
    .agg(
        F.sum("amount_cents").alias("revenue_cents"),
        F.count("*").alias("purchases"),
    )
)

daily.writeTo("finance.daily_revenue").createOrReplace()
print("finance.daily_revenue written")
