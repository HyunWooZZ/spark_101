"""L1-1 reference: count bronze.events per event type."""

from pyspark.sql import functions as F

import studio

spark = studio.session()
print(f"Connected to Spark {spark.version}, session {spark.session_id}")

events = spark.table("bronze.events")
counts = events.groupBy("event_type").agg(F.count("*").alias("events"))
counts.writeTo("scratch.event_counts").createOrReplace()
print("done")

# Your session lives on the shared server, which would keep it for an hour.
spark.stop()
