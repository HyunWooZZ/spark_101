"""L1-1: count bronze.events per event type into scratch.event_counts.

Run it with `quest check L1-1`, which also grades it.
"""

from pyspark.sql import functions as F

import studio

spark = studio.session()
print(f"Connected to Spark {spark.version}, session {spark.session_id}")

events = spark.table("bronze.events")

# TODO: Group the events by event_type and count them, with the count in a
#       column named events. Nothing runs yet: which line below makes Spark
#       start working, and where does that work happen?
counts = events

# TODO: Write counts to scratch.event_counts, replacing whatever was there.

print("done")
