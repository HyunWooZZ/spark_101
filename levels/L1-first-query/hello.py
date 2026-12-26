"""L1-1: count bronze.events per event type into scratch.event_counts.

Run it with `quest check L1-1`, which also grades it.
"""

from pyspark.sql import functions as F

import studio

spark = studio.session()
print(f"Connected to Spark {spark.version}, session {spark.session_id}")

events = spark.table("bronze.events")

# TODO(L1-1): count the events per event_type, in a column named events.
#             Nothing runs yet: which line below makes Spark start working?
counts = events

# TODO(L1-1): write counts to scratch.event_counts, replacing whatever was there.

print("done")

# Your session lives on the shared server, which would keep it for an hour.
spark.stop()
