"""L19-1: another team's ingest, then your maintenance of the table it writes.

`quest show L19-1` has the rules. Run it with `quest check L19-1`.
"""

from pyspark.sql import functions as F

import studio

TABLE = "silver.events_live"

spark = studio.session()

# --- The ingest: another team's job. Leave it as it is. ---------------------
# (It also reads bronze.events again for every day. That is theirs to fix.)
spark.sql(f"""
    CREATE OR REPLACE TABLE {TABLE} (
        event_id STRING, player_id STRING, event_type STRING, event_time TIMESTAMP,
        amount_cents BIGINT, item_id STRING, country STRING)
    USING iceberg PARTITIONED BY (days(event_time))
    TBLPROPERTIES ('write.distribution-mode' = 'none')
""")
events = spark.table("bronze.events").dropDuplicates(["event_id"]).withColumn("day", F.to_date("event_time"))
for day in [r.day for r in events.select("day").distinct().orderBy("day").collect()]:
    events.filter(F.col("day") == day).drop("day").repartition(3).writeTo(TABLE).append()
print(f"{TABLE}: ingest done")

# --- Maintenance: yours. ---------------------------------------------------
# TODO(L19-1a): how many files does each day have now, and which procedure
#               rewrites them into fewer?
# TODO(L19-1b): how many snapshots are there after that, and what do the old ones
#               still hold on to?
spark.stop()
