"""L2-1: finance's two morning reports from one read of bronze.events.

The SLA (`quest show L2-1`) has the rules. Run it with `quest check L2-1`.
"""

from pyspark.sql import functions as F

import studio

spark = studio.session()

# L1's rules, already right.
paid = (
    spark.table("bronze.events")
    .filter((F.col("event_type") == "purchase") & F.col("amount_cents").isNotNull())
    .dropDuplicates(["event_id"])
)

# The previous owner liked to see how many purchases there were.
print(f"{paid.count()} paid purchases")

# TODO: How many times does this script read bronze.events? Each action
#       above and below runs its plan from the start. Make it read the table
#       once, and leave the server's memory as you found it.

daily = paid.groupBy(F.to_date("event_time").alias("day")).agg(
    F.sum("amount_cents").alias("revenue_cents"),
    F.count("*").alias("purchases"),
)
daily.writeTo("finance.daily_revenue").createOrReplace()

by_country = paid.groupBy("country").agg(
    F.sum("amount_cents").alias("revenue_cents"),
    F.count("*").alias("purchases"),
)
by_country.writeTo("finance.country_revenue").createOrReplace()

print("finance reports written")
