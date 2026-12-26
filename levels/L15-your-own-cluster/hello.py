"""L15-1: L1's first query, as a batch application of its own.

quest submits hello-app.yaml with this file as its main program.
"""

from pyspark.sql import functions as F

import studio

spark = studio.session()
spark.table("bronze.events").groupBy("event_type").agg(F.count("*").alias("events")).writeTo(
    "scratch.event_counts"
).createOrReplace()
print("scratch.event_counts written")
spark.stop()
